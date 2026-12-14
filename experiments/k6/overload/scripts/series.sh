#!/usr/bin/env bash
# Experiment 2a series: X from a closed loop, then each arm in order at 3X, each on a reset proxy.
# Invalid run: an ejection in the load, a dropped iteration, swap-in over SWAPIN_MAX, a non-200 in X.
# Stops at an invalid run or at OUTDIR/STOP; the commit it ran on goes to OUTDIR/commit.txt.
#
#   series.sh fakeworker OUTDIR "admission passthrough admission passthrough admission passthrough"
#   series.sh ollama OUTDIR "smoke admission passthrough"     smoke: a short pass-through, discarded
#   X=6.8 P99_MS=603 START=3 series.sh ...   reuses the X run, numbers runs from 3
set -u
unset QUEUE MAX_QUEUE_WAIT DEADLINE ATTEMPT_TIMEOUT # set per arm only

if [ $# -ne 3 ]; then
  echo "usage: $0 ollama|fakeworker OUTDIR ARMS" >&2
  exit 2
fi
POOL=$1
ROOT=$(cd "$(dirname "$0")/../../../.." && pwd)
# Read before OUTDIR exists; results are data, so only code changes count as dirty.
COMMIT=$(git -C "$ROOT" rev-parse HEAD)
DIRTY=$(git -C "$ROOT" status --porcelain -- . ':!experiments/k6/results')
mkdir -p "$2"
OUT=$(cd "$2" && { pwd -W 2>/dev/null || pwd; }) # a path k6 can open on Windows too
ARMS=$3

case $POOL in
ollama)
  COMPOSE=deploy/compose/ollama.yaml
  D=21s # 5x 4017 ms alone (calibrate), rounded up as in exp 3
  D_MS=21000
  ALONE=4017ms
  WARMUP_DURATION=${WARMUP_DURATION:-5m} # unmeasured load before X, so X starts on a warm VM
  X_DURATION=${X_DURATION:-10m}
  DURATION=${DURATION:-10m}
  SMOKE_DURATION=3m
  STEP_MS=1000 # max queue wait rounded down to this
  BIN=10s
  SWAPIN_MAX=${SWAPIN_MAX:-5000}
  ;;
fakeworker)
  COMPOSE=deploy/compose/compose.yaml
  export FAKE_LATENCY=prefill=400ms
  D=2s
  D_MS=2000
  ALONE=400ms
  WARMUP_DURATION=0
  X_DURATION=${X_DURATION:-2m}
  DURATION=${DURATION:-5m}
  SMOKE_DURATION=1m
  STEP_MS=100
  BIN=1s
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

# hostmem prints the host's available memory and the pages Windows reads back from disk per second.
hostmem() {
  powershell.exe -NoProfile -Command "(Get-Counter '\\Memory\\Available MBytes','\\Memory\\Pages Input/sec').CounterSamples |
    ForEach-Object { [int]\$_.CookedValue }" | tr -d '\r' | paste -sd' ' | awk '{ print "availMB=" $1, "pagesIn/s=" $2 }'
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

# idle waits until both Ollama workers are under 5% CPU, as a cancelled request may still run.
idle() {
  local c cpu busy
  for _ in $(seq 60); do
    busy=0
    for c in wpcp-ollama-a wpcp-ollama-b; do
      cpu=$(docker stats --no-stream --format '{{.CPUPerc}}' "$c" | tr -d '%\r')
      [ "${cpu%%.*}" -lt 5 ] || busy=1
    done
    [ "$busy" -eq 0 ] && return 0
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

# warm sends requests one at a time until both Ollama workers hold the model.
warm() {
  local c n
  for _ in 1 2 3; do
    (cd experiments/k6 && k6 run -q -e POOL=ollama -e MODE=warmup overload.js > /dev/null 2>&1)
    n=0
    for c in wpcp-ollama-a wpcp-ollama-b; do
      docker exec "$c" ollama ps 2>/dev/null | grep -q llama32 && n=$((n + 1))
    done
    [ "$n" -eq 2 ] && return 0
  done
  return 1
}

# proxy_env prints the compose variables of arm $1; for x and admission k6 sends the deadline.
proxy_env() {
  case $1 in
  warmup | x) echo "QUEUE=16 MAX_QUEUE_WAIT=$D" ;;
  admission) echo "QUEUE=16 MAX_QUEUE_WAIT=$MQW" ;;
  smoke | passthrough) echo "QUEUE=1000000 MAX_QUEUE_WAIT=0 DEADLINE=1h ATTEMPT_TIMEOUT=59m" ;;
  esac
}

# reset recreates the proxy (the whole fakeworker pool) for arm $1 and waits until the pool is ready.
reset() {
  if [ "$POOL" = ollama ]; then
    env $(proxy_env "$1") $C up -d --no-build --no-deps --force-recreate adapter-a adapter-b wpcp \
      > /dev/null 2>&1
  else
    $C down -t 0 > /dev/null 2>&1
    env $(proxy_env "$1") $C up -d --no-build > /dev/null 2>&1
  fi
  wait_live || return 1
  [ "$POOL" = ollama ] || return 0
  warm || return 1
  local t0=$SECONDS p0
  p0=$(pswpin)
  idle || { echo "Ollama still busy"; return 1; }
  settle || { echo "machine not settled"; return 1; }
  echo "settled in $((SECONDS - t0)) s, swap-in $(($(pswpin) - p0)) pages, host $(hostmb) MB"
}

# load runs k6 for arm $1 into CSV $2 for duration $3: a closed loop for warmup and x, RATE otherwise.
load() {
  local arm=$1 mode=rate
  case $arm in warmup | x) arm=admission; mode=closed ;; esac
  [ "$arm" = smoke ] && arm=passthrough
  (cd experiments/k6 && K6_CSV_TIME_FORMAT=rfc3339_nano k6 run -q -e POOL="$POOL" -e ARM="$arm" \
    -e MODE="$mode" -e RATE="${RATE:-1}" -e DURATION="$3" -e DEADLINE="$D" \
    --out csv="$2" overload.js 2>&1 | grep -E "http_req_duration|http_req_failed|dropped")
}

# durations prints the value and status of every http_req_duration row of k6 CSV $1.
durations() {
  awk -F, 'NR == 1 { for (i = 1; i <= NF; i++) col[$i] = i; next }
    $col["metric_name"] == "http_req_duration" { print $col["metric_value"], $col["status"] }' "$1"
}

# dropped prints the number of dropped iterations in k6 CSV $1.
dropped() {
  awk -F, 'NR == 1 { for (i = 1; i <= NF; i++) col[$i] = i; next }
    $col["metric_name"] == "dropped_iterations" { n += $col["metric_value"] } END { print n + 0 }' "$1"
}

# report runs the placement report over window $1; the rest are its flags, then CSV files.
report() {
  local dur=$1
  shift
  go run ./experiments/k6/placement -duration "$dur" -deadline prefill="$D" -alone prefill="$ALONE" "$@" |
    sed "s#$OUT/##" # file names only, so a log holds no local path
}

# one runs arm $1 as run $2 for duration $3 and fails if the run cannot start or is invalid.
one() {
  local arm=$1 tag=$2 dur=$3 stop="$OUT/.stop-$2" since in0=0 swapin=0 why=""
  echo
  echo "######## run $tag $(date +%T)"
  [ -e "$OUT/STOP" ] && { echo "STOP: $OUT/STOP found"; return 1; }
  reset "$arm" || { echo "ABORT: pool not ready (live workers $(live))"; return 1; }
  echo "live workers $(live), proxy $(proxy_env "$arm")"
  [ -e "$OUT/STOP" ] && { echo "STOP: $OUT/STOP found"; return 1; }
  # A worker ejected while the proxy started would leave the load on one worker.
  [ "$(live)" -ge 2 ] || { echo "ABORT: live workers $(live) before the load"; return 1; }

  rm -f "$stop"
  # Diagnosis only: queue and in-flight count from the proxy, swap-in and worker CPU from the host.
  (while [ ! -e "$stop" ]; do
    printf '{"at":"%s","state":%s}\n' "$(date -u +%FT%TZ)" "$(curl -s -m 1 localhost:9090/debug/state)"
    sleep 1
  done) > "$OUT/state-$tag.jsonl" 2> /dev/null &
  if [ "$POOL" = ollama ]; then
    in0=$(pswpin)
    (while [ ! -e "$stop" ]; do
      echo "$(date +%T) pswpin $(pswpin)"
      n=0; while [ $n -lt 60 ] && [ ! -e "$stop" ]; do sleep 1; n=$((n + 1)); done
    done) > "$OUT/vmswap-$tag.txt" 2> /dev/null &
    (while [ ! -e "$stop" ]; do
      echo "$(date +%T) $(hostmem)"
      n=0; while [ $n -lt 30 ] && [ ! -e "$stop" ]; do sleep 1; n=$((n + 1)); done
    done) > "$OUT/hostmem-$tag.txt" 2> /dev/null &
    (while [ ! -e "$stop" ]; do
      docker stats --no-stream --format "$(date +%T) {{.Name}} {{.CPUPerc}}" \
        wpcp-ollama-a wpcp-ollama-b
    done) > "$OUT/cpu-$tag.txt" 2> /dev/null &
  fi

  since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  load "$arm" "$OUT/run-$tag.csv" "$dur"
  touch "$stop"
  wait
  rm -f "$stop"

  $C logs wpcp > "$OUT/proxy-$tag.log" 2>&1
  ejects=$($C logs --since "$since" wpcp 2>&1 | grep -c 'health: ejected')
  drops=$(dropped "$OUT/run-$tag.csv")
  [ "$POOL" = ollama ] && swapin=$(($(pswpin) - in0))
  report "$dur" "$OUT/run-$tag.csv" | sed -n '5,8p'
  echo "run $tag: ejections $ejects, dropped iterations $drops, swap-in $swapin pages"
  [ "$ejects" -eq 0 ] || why="$why ejections $ejects"
  [ "$drops" -eq 0 ] || why="$why dropped iterations $drops"
  if [ "$SWAPIN_MAX" -gt 0 ] && [ "$swapin" -gt "$SWAPIN_MAX" ]; then
    why="$why swap-in $swapin pages"
  fi
  if [ "$arm" = x ] && durations "$OUT/run-$tag.csv" | grep -qv ' 200$'; then
    why="$why non-200 in X"
  fi
  [ "$arm" = warmup ] && return 0 # its only job is to page the VM in
  [ -z "$why" ] && return 0
  echo "STOP: run $tag invalid:$why"
  return 1
}

START=${START:-1}
commitfile=$OUT/commit.txt
[ "$START" -eq 1 ] || commitfile=$OUT/commit-$START.txt
{ echo "$COMMIT"; [ -z "$DIRTY" ] || echo "$DIRTY" | sed 's/^/dirty: /'; } > "$commitfile"
echo "commit $COMMIT ($(grep -c "^dirty" "$commitfile") changed files)"
echo "######## build $(date +%T)"
$C build -q || exit 1
env $(proxy_env x) $C up -d --no-build > /dev/null 2>&1

if [ -z "${X:-}" ]; then
  if [ "$WARMUP_DURATION" != 0 ]; then
    one warmup warmup "$WARMUP_DURATION" || exit 1
  fi
  one x x "$X_DURATION" || exit 1
  X=$(report "$X_DURATION" "$OUT/run-x.csv" | sed -n 's/.*: goodput \([0-9.]*\)\/s of.*/\1/p')
  P99_MS=$(durations "$OUT/run-x.csv" | awk '$2 == 200 { print $1 }' | sort -n |
    awk '{ v[NR] = $1 } END { i = int(NR * 0.99); if (i < NR * 0.99) i++; printf "%d", v[i] }')
fi
# Fixed before the first measured run: rate 3X, and a max queue wait that leaves a p99 service time.
RATE=$(awk -v x="$X" 'BEGIN { printf "%.3f", 3 * x }')
MQW_MS=$(((D_MS - P99_MS) / STEP_MS * STEP_MS))
if [ -z "$X" ] || [ "$MQW_MS" -le 0 ]; then
  echo "ABORT: X '$X', p99 ${P99_MS} ms leave no max queue wait under $D"
  exit 1
fi
MQW=${MQW_MS}ms
echo
echo "X $X/s, p99 of 200 in X $P99_MS ms, rate $RATE/s, max queue wait $MQW" | tee -a "$OUT/params.txt"

i=$((START - 1))
for arm in $ARMS; do
  case $arm in
  admission | passthrough) i=$((i + 1)); tag=$i-$arm; dur=$DURATION ;;
  smoke) tag=smoke; dur=$SMOKE_DURATION ;;
  *) echo "$0: arm $arm, want admission, passthrough or smoke" >&2; exit 2 ;;
  esac
  one "$arm" "$tag" "$dur" || break
done

echo
echo "######## report $(date +%T)"
for arm in admission passthrough; do
  files=$(ls "$OUT"/run-*-"$arm".csv 2> /dev/null)
  [ -n "$files" ] && report "$DURATION" $files
done
files=$(ls "$OUT"/run-*-admission.csv "$OUT"/run-*-passthrough.csv 2> /dev/null | sort -V)
[ -n "$files" ] && report "$DURATION" -bins "$BIN" $files > "$OUT/bins.csv"
