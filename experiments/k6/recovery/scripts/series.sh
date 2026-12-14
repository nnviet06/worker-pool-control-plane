#!/usr/bin/env bash
# Experiment 1 series: one run per fault on worker a, in the given order, each on a reset pool.
# Invalid run: non-200 before the fault, no fault, swap-in, or any load ejection but one of a.
# Stops at an invalid run or at OUTDIR/STOP; the commit it ran on goes to OUTDIR/commit.txt.
#
#   RATE=0.12 series.sh ollama OUTDIR "stop cut stop cut ..."
#   series.sh fakeworker OUTDIR "stop cut stop cut stop cut"
#   START=8 RATE=0.12 series.sh ollama OUTDIR "cut stop ..." numbers runs from 8, commit in commit-8.txt
set -u

if [ $# -ne 3 ]; then
  echo "usage: $0 ollama|fakeworker OUTDIR FAULTS" >&2
  exit 2
fi
POOL=$1
ROOT=$(cd "$(dirname "$0")/../../../.." && pwd)
# Read before OUTDIR exists; results are data, so only code changes count as dirty.
COMMIT=$(git -C "$ROOT" rev-parse HEAD)
DIRTY=$(git -C "$ROOT" status --porcelain -- . ':!experiments/k6/results')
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

hostmb() {
  powershell.exe -NoProfile -Command \
    "[int]((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1024)" | tr -d '\r'
}

# settle waits until the VM pages in under SETTLE_PAGES in 30 s and the host has SETTLE_MB free.
settle() {
  local end=$((SECONDS + ${SETTLE_MAX:-600})) a b
  b=$(pswpin)
  while [ "$SECONDS" -lt "$end" ]; do
    sleep 30
    a=$b
    b=$(pswpin)
    if [ $((b - a)) -lt "${SETTLE_PAGES:-150}" ] && [ "$(hostmb)" -ge "${SETTLE_MB:-1200}" ]; then
      return 0
    fi
  done
  return 1
}

# idle waits until Ollama a has finished a request left over from a cut, whose cancel was lost.
idle() {
  for _ in $(seq 24); do
    cpu=$(docker stats --no-stream --format '{{.CPUPerc}}' wpcp-ollama-a | tr -d '%\r')
    [ "${cpu%%.*}" -lt 5 ] && return 0
    sleep 5
  done
  return 1
}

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

# reset recreates adapter a and the proxy, Ollama a only after a stop (the whole fakeworker pool).
reset() {
  if [ "$POOL" = ollama ]; then
    services="adapter-a wpcp"
    [ "$(docker inspect -f '{{.State.Running}}' wpcp-ollama-a 2> /dev/null)" = true ] ||
      services="ollama-a $services"
    echo "recreate $services"
    MAX_QUEUE_WAIT=$MAX_QUEUE_WAIT $C up -d --no-build --no-deps --force-recreate \
      $services > /dev/null 2>&1
  else
    $C down -t 0 > /dev/null 2>&1
    MAX_QUEUE_WAIT=$MAX_QUEUE_WAIT $C up -d --no-build > /dev/null 2>&1
  fi
  wait_live || return 1
  [ "$POOL" = ollama ] || return 0
  warm || return 1
  t0=$SECONDS
  p0=$(pswpin)
  settle || { echo "machine not settled"; return 1; }
  idle || { echo "Ollama a still busy"; return 1; }
  echo "settled in $((SECONDS - t0)) s, swap-in $(($(pswpin) - p0)) pages, host $(hostmb) MB"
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

START=${START:-1}
commitfile=$OUT/commit.txt
[ "$START" -eq 1 ] || commitfile=$OUT/commit-$START.txt
{ echo "$COMMIT"; [ -z "$DIRTY" ] || echo "$DIRTY" | sed 's/^/dirty: /'; } > "$commitfile"
echo "commit $COMMIT ($(grep -c "^dirty" "$commitfile") changed files)"
echo "######## build $(date +%T)"
$C build -q || exit 1
docker build -q --target netem -t wpcp-netem -f deploy/compose/Dockerfile . > /dev/null || exit 1
MAX_QUEUE_WAIT=$MAX_QUEUE_WAIT $C up -d --no-build > /dev/null 2>&1

i=$((START - 1))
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
  [ -e "$OUT/STOP" ] && { echo "STOP: $OUT/STOP found"; break; }
  if ! reset; then
    echo "ABORT: pool not ready (live workers $(live))"
    exit 1
  fi
  echo "live workers $(live)"
  [ -e "$OUT/STOP" ] && { echo "STOP: $OUT/STOP found"; break; }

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
  since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  load "$OUT/run-$tag.csv"
  wait "$fpid"
  touch "$stopfile"
  wait
  rm -f "$stopfile"

  swapin=0
  [ "$SWAPIN_MAX" -gt 0 ] && swapin=$(($(pswpin) - in0))
  $C logs wpcp > "$OUT/proxy-$tag.log" 2>&1
  # Only the load counts; the new proxy may eject a worker that is still starting.
  $C logs --since "$since" wpcp > "$OUT/.load-$tag.log" 2>&1
  ejects=$(grep -c 'health: ejected' "$OUT/.load-$tag.log")
  ejects_a=$(grep -c 'health: ejected a ' "$OUT/.load-$tag.log")
  rm -f "$OUT/.load-$tag.log"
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
