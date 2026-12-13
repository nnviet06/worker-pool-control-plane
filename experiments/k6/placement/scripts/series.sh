#!/bin/sh
# Experiment 3 series: one run per config in the given order, RATE requests per second for DURATION each.
# Each run restarts the proxy, needs 2 live workers, samples /debug/state, and stops the series if invalid.
#
#   series.sh OUTDIR DURATION "leastinflight contention ..."
#
# A config is a scorer name, or contention:FILE for a table under deploy/compose (default $TABLE).
# Settings come from the environment; the defaults are the Ollama main run. For fakeworker:
#   COMPOSE=deploy/compose/compose.yaml RATE=... DEADLINE_PREFILL=2s DEADLINE_DECODE=4s \
#   MAX_QUEUE_WAIT=4s ALONE=prefill=400ms,decode=800ms SWAPIN_MAX=0 series.sh ...
# A run is invalid with a 502, an ejection, or more VM swap-in pages than SWAPIN_MAX (0: not checked).
set -u
export MSYS_NO_PATHCONV=1 # Git Bash: keep /config/... paths as they are for docker

ROOT=$(cd "$(dirname "$0")/../../../.." && pwd)
mkdir -p "$1"
OUT=$(cd "$1" && { pwd -W 2>/dev/null || pwd; }) # a path k6 can open on Windows too
DURATION=$2
ORDER=$3
COMPOSE=${COMPOSE:-deploy/compose/ollama.yaml}
TABLE=${TABLE:-slowdown-ollama.json}
RATE=${RATE:-0.28}
DEADLINE_PREFILL=${DEADLINE_PREFILL:-21s}
DEADLINE_DECODE=${DEADLINE_DECODE:-39s}
MAX_QUEUE_WAIT=${MAX_QUEUE_WAIT:-39s}
ALONE=${ALONE:-prefill=4017ms,decode=7710ms}
SWAPIN_MAX=${SWAPIN_MAX:-5000}
PYTHON=${PYTHON:-python}

cd "$ROOT"
C="timeout 120 docker compose -f $COMPOSE"

# VM swap counters, read from the Docker Desktop VM.
pswpin() { wsl -d docker-desktop sh -c "grep pswpin /proc/vmstat" | cut -d' ' -f2; }
snap() {
  [ "$SWAPIN_MAX" -gt 0 ] || return 0
  echo "== $1 $(date +%T)"
  wsl -d docker-desktop sh -c "grep -E 'pswpin|pswpout' /proc/vmstat; grep -E 'MemAvailable|SwapFree' /proc/meminfo" | tr '\n' ' '
  echo
}

i=0
csvs=""
for config in $ORDER; do
  i=$((i + 1))
  scorer=${config%%:*}
  table=""
  tag="$i-$scorer"
  if [ "$scorer" = contention ]; then
    file=$TABLE
    [ "$config" != "$scorer" ] && file=${config#*:}
    table=/config/$file
    [ "$config" != "$scorer" ] && tag="$i-$scorer-$(basename "$file" .json)"
  fi
  echo
  echo "######## run $tag $(date +%T)"
  SCORER=$scorer SLOWDOWN=$table MAX_QUEUE_WAIT=$MAX_QUEUE_WAIT \
    $C up -d --no-build --no-deps --force-recreate wpcp 2>&1 | tail -1
  docker inspect "$($C ps -q wpcp)" --format '{{join .Args " "}}' |
    grep -o -- '-scorer=[^ ]*\|-slowdown=[^ ]*\|-max-queue-wait=[^ ]*' | tr '\n' ' '
  echo

  live=0
  for s in $(seq 1 60); do
    live=$(curl -s -m 2 localhost:9090/debug/state | grep -o '"live":true' | wc -l)
    [ "$live" -ge 2 ] && break
    sleep 1
  done
  echo "live=$live after ${s}s"
  [ "$live" -ge 2 ] || { echo "ABORT: fewer than 2 live workers"; exit 1; }

  snap before
  in0=0
  [ "$SWAPIN_MAX" -gt 0 ] && in0=$(pswpin)

  # Samplers run until the stop file appears after k6 ends.
  stop="$OUT/.stop-$tag"
  rm -f "$stop"
  ( while [ ! -e "$stop" ]; do curl -s -m 1 localhost:9090/debug/state; echo; sleep 1; done ) \
    > "$OUT/state-$tag.jsonl" 2>/dev/null &
  if [ "$SWAPIN_MAX" -gt 0 ]; then
    ( while [ ! -e "$stop" ]; do
        echo "$(date +%T) pswpin $(pswpin)"
        n=0; while [ $n -lt 60 ] && [ ! -e "$stop" ]; do sleep 1; n=$((n + 1)); done
      done ) > "$OUT/vmswap-$tag.txt" 2>/dev/null &
  fi

  ( cd experiments/k6 && K6_CSV_TIME_FORMAT=rfc3339_nano timeout 7200 k6 run -q \
      -e MODE=rate -e RATE="$RATE" -e DURATION="$DURATION" \
      -e DEADLINE_PREFILL="$DEADLINE_PREFILL" -e DEADLINE_DECODE="$DEADLINE_DECODE" \
      --out csv="$OUT/run-$tag.csv" placement.js 2>&1 | grep -E "http_req_duration|http_req_failed|failed" )
  touch "$stop"
  wait
  rm -f "$stop"

  snap after
  swapin=0
  [ "$SWAPIN_MAX" -gt 0 ] && swapin=$(($(pswpin) - in0))
  n502=$(grep -c '^http_reqs,.*,502,' "$OUT/run-$tag.csv")
  ejects=$($C logs wpcp 2>&1 | grep -c 'health: ejected')
  "$PYTHON" experiments/k6/placement/scripts/pairs.py "$OUT/state-$tag.jsonl"
  echo "run $tag: swap-in $swapin pages (max $SWAPIN_MAX), 502s $n502, ejections $ejects"
  csvs="$csvs $OUT/run-$tag.csv"
  if [ "$n502" -gt 0 ] || [ "$ejects" -gt 0 ] || { [ "$SWAPIN_MAX" -gt 0 ] && [ "$swapin" -gt "$SWAPIN_MAX" ]; }; then
    echo "STOP: run $tag invalid"
    break
  fi
done

echo
echo "######## report $(date +%T)"
go run ./experiments/k6/placement -duration "$DURATION" \
  -deadline "prefill=$DEADLINE_PREFILL,decode=$DEADLINE_DECODE" -alone "$ALONE" $csvs
