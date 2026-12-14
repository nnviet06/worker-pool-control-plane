#!/usr/bin/env bash
# Experiment 1 series: one run per fault on worker a, in the given order, each on a reset pool.
# A run is invalid with a non-200 before the fault, no fault, any ejection but one of a, or swap-in.
# The series stops at an invalid run; the commit it ran on goes to OUTDIR/commit.txt.
#
#   RATE=0.12 series.sh ollama OUTDIR "stop cut stop cut ..."
#   series.sh fakeworker OUTDIR "stop cut stop cut stop cut"
set -u

if [ $# -ne 3 ]; then
  echo "usage: $0 ollama|fakeworker OUTDIR FAULTS" >&2
  exit 2
fi
POOL=$1
ROOT=$(cd "$(dirname "$0")/../../../.." && pwd)
mkdir -p "$2"
OUT=$(cd "$2" && { pwd -W 2>/dev/null || pwd; }) # a path k6 can open on Windows too
FAULTS=$3

case $POOL in
ollama)
  COMPOSE=deploy/compose/ollama.yaml
  RATE=${RATE:?set RATE from X1}
  DURATION=${DURATION:-5m}
  PRE=${PRE:-120} # seconds before the fault
  BUSY=a          # then wait until a holds a request
  BUSY_TIMEOUT=${BUSY_TIMEOUT:-60}
  MAX_QUEUE_WAIT=${MAX_QUEUE_WAIT:-39s}
  GOODPUT_DEADLINE=39s
  SWAPIN_MAX=${SWAPIN_MAX:-5000}
  ;;
fakeworker)
  COMPOSE=deploy/compose/compose.yaml
  RATE=${RATE:-6}
  DURATION=${DURATION:-30s}
  PRE=${PRE:-10}
  BUSY= # a request lasts 200 ms, less than a fault takes to land
  BUSY_TIMEOUT=0
  MAX_QUEUE_WAIT=${MAX_QUEUE_WAIT:-2s}
  GOODPUT_DEADLINE=5s
  SWAPIN_MAX=0
  ;;
*)
  echo "$0: pool $POOL, want ollama or fakeworker" >&2
  exit 2
  ;;
esac

cd "$ROOT"
C="timeout 300 docker compose -f $COMPOSE"

# VM swap counters, read from the Docker Desktop VM.
pswpin() { wsl -d docker-desktop sh -c "grep pswpin /proc/vmstat" | cut -d' ' -f2; }

live() { curl -s -m 2 localhost:9090/debug/state | grep -o '"live":true' | wc -l; }

wait_live() {
  for _ in $(seq 60); do
    [ "$(live)" -ge 2 ] && return 0
    sleep 1
  done
  return 1
}

# warm sends requests one at a time until both Ollama workers hold the model; loads never overlap.
warm() {
  for _ in 1 2 3; do
    (cd experiments/k6 && k6 run -q -e MODE=warmup placement.js > /dev/null 2>&1)
    n=0
    for c in wpcp-ollama-a wpcp-ollama-b; do
      docker exec "$c" ollama ps 2>/dev/null | grep -q llama32 && n=$((n + 1))
    done
    [ "$n" -eq 2 ] && return 0
  done
  return 1
}

# reset recreates worker a and the proxy (the whole pool on fakeworker) and waits until both serve.
reset() {
  if [ "$POOL" = ollama ]; then
    MAX_QUEUE_WAIT=$MAX_QUEUE_WAIT $C up -d --no-build --no-deps --force-recreate \
      ollama-a adapter-a wpcp > /dev/null 2>&1
  else
    $C down -t 0 > /dev/null 2>&1
    MAX_QUEUE_WAIT=$MAX_QUEUE_WAIT $C up -d --no-build > /dev/null 2>&1
  fi
  wait_live || return 1
  [ "$POOL" = ollama ] || return 0
  warm
}

load() {
  if [ "$POOL" = ollama ]; then
    (cd experiments/k6 && K6_CSV_TIME_FORMAT=rfc3339_nano k6 run -q -e MODE=rate -e SAFE=true \
      -e RATE="$RATE" -e DURATION="$DURATION" -e DEADLINE_PREFILL=21s -e DEADLINE_DECODE=39s \
      --out csv="$1" placement.js 2>&1 | grep -E "http_req_duration|http_req_failed|failed")
  else
    K6_CSV_TIME_FORMAT=rfc3339_nano k6 run -q -e RATE="$RATE" -e DURATION="$DURATION" \
      -e FAULT=none --out csv="$1" experiments/k6/worker-death.js 2>&1 | grep -E "success|failed"
  fi
}

target() {
  case $POOL:$1 in # Ollama itself is stopped, its adapter cut off
  ollama:stop) echo wpcp-ollama-a ;;
  ollama:cut) $C ps --format '{{.Name}}' adapter-a ;;
  *) echo fakeworker-a ;;
  esac
}

{ git rev-parse HEAD; git status --porcelain | sed 's/^/dirty: /'; } > "$OUT/commit.txt"
echo "commit $(head -1 "$OUT/commit.txt") ($(grep -c "^dirty" "$OUT/commit.txt") changed files)"
echo "######## build $(date +%T)"
$C build -q || exit 1
docker build -q --target netem -t wpcp-netem -f deploy/compose/Dockerfile . > /dev/null || exit 1
MAX_QUEUE_WAIT=$MAX_QUEUE_WAIT $C up -d --no-build > /dev/null 2>&1

i=0
for fault in $FAULTS; do
  i=$((i + 1))
  tag="$i-$fault"
  case $fault in
  stop) script=stop-worker.sh ;;
  cut) script=cut-network.sh ;;
  *) echo "$0: fault $fault, want stop or cut" >&2; exit 2 ;;
  esac
  echo
  echo "######## run $tag $(date +%T)"
  if ! reset; then
    echo "ABORT: pool not ready (live workers $(live))"
    exit 1
  fi
  echo "live workers $(live)"

  stopfile="$OUT/.stop-$tag"
  rm -f "$stopfile"
  in0=0
  if [ "$SWAPIN_MAX" -gt 0 ]; then
    in0=$(pswpin)
    (while [ ! -e "$stopfile" ]; do
      echo "$(date +%T) pswpin $(pswpin)"
      n=0; while [ $n -lt 60 ] && [ ! -e "$stopfile" ]; do sleep 1; n=$((n + 1)); done
    done) > "$OUT/vmswap-$tag.txt" 2> /dev/null &
  fi

  BUSY=$BUSY BUSY_TIMEOUT=$BUSY_TIMEOUT bash "experiments/faults/$script" "$(target "$fault")" \
    "$PRE" > "$OUT/fault-$tag.txt" 2>&1 &
  fpid=$!
  load "$OUT/run-$tag.csv"
  wait "$fpid"
  touch "$stopfile"
  wait
  rm -f "$stopfile"

  swapin=0
  [ "$SWAPIN_MAX" -gt 0 ] && swapin=$(($(pswpin) - in0))
  $C logs wpcp > "$OUT/proxy-$tag.log" 2>&1
  ejects=$(grep -c 'health: ejected' "$OUT/proxy-$tag.log")
  ejects_a=$(grep -c 'health: ejected a ' "$OUT/proxy-$tag.log")
  at=$(sed -n 's/^fault-at //p' "$OUT/fault-$tag.txt")

  why=""
  if [ -z "$at" ]; then
    why="$why no fault"
  else
    go run ./experiments/k6/recovery -in "$OUT/run-$tag.csv" -fault-at "$at" \
      -deadline "$GOODPUT_DEADLINE" > "$OUT/series-$tag.csv" 2> "$OUT/summary-$tag.txt"
    cat "$OUT/summary-$tag.txt"
    not200=$(sed -n 's/^before the fault: *[0-9]* requests, \([0-9]*\) not 200$/\1/p' \
      "$OUT/summary-$tag.txt")
    [ "${not200:-1}" -eq 0 ] || why="$why non-200 before the fault"
  fi
  if [ "$ejects" -ne 1 ] || [ "$ejects_a" -ne 1 ]; then
    why="$why ejections $ejects (of a $ejects_a)"
  fi
  if [ "$SWAPIN_MAX" -gt 0 ] && [ "$swapin" -gt "$SWAPIN_MAX" ]; then
    why="$why swap-in $swapin pages"
  fi
  echo "run $tag: fault $at, swap-in $swapin pages, ejections $ejects"
  if [ -n "$why" ]; then
    echo "STOP: run $tag invalid:$why"
    break
  fi
done
