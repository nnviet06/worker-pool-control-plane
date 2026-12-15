#!/usr/bin/env bash
# Experiment 2b series: X from a warmed closed loop, then each arm in order, warm X/2, load 2X.
# Invalid: ejection, dropped iteration, swap-in over SWAPIN_MAX, X errors but 504, few warm 200s.
# Stops at an invalid run or at OUTDIR/STOP; X and p99 come from OUTDIR/params.txt when it exists.
#
#   series.sh ollama OUTDIR "smoke static gradient"           smoke: a short gradient run, discarded
#   START=3 series.sh ollama OUTDIR "gradient static static gradient"   runs 3 to 6, same params
#   series.sh fakeworker OUTDIR "static gradient"
set -u
unset SCORER SLOWDOWN LIMITER LIMIT_WINDOW QUEUE MAX_QUEUE_WAIT DEADLINE ATTEMPT_TIMEOUT # per arm only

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
PYTHON=${PYTHON:-python}
MIN_WARM=20 # MinSamples of the gradient limiter

case $POOL in
ollama)
  COMPOSE=deploy/compose/ollama.yaml
  DP=21s DD=39s # 5x alone (calibrate), rounded up as in exp 3
  ALONE=prefill=4017ms,decode=7710ms
  WARMUP_DURATION=${WARMUP_DURATION:-5m} # unmeasured load before X, so X starts on a warm VM
  X_WARM=5m X_DURATION=${X_DURATION:-10m} # one closed loop, measured after X_WARM
  WARM=${WARM:-10m} DURATION=${DURATION:-20m}
  SMOKE_WARM=10m SMOKE_DURATION=5m
  WINDOW=5m
  STEP_MS=1000 # max queue wait rounded down to this
  BIN=30s
  SWAPIN_MAX=${SWAPIN_MAX:-5000}
  ;;
fakeworker)
  COMPOSE=deploy/compose/compose.yaml
  export FAKE_LATENCY=prefill=400ms,decode=800ms
  DP=2s DD=4s
  ALONE=prefill=400ms,decode=800ms
  WARMUP_DURATION=0
  X_WARM=20s X_DURATION=${X_DURATION:-1m}
  WARM=${WARM:-30s} DURATION=${DURATION:-2m}
  SMOKE_WARM=30s SMOKE_DURATION=1m
  WINDOW=10s
  STEP_MS=100
  BIN=5s
  SWAPIN_MAX=0
  ;;
*)
  echo "$0: pool $POOL, want ollama or fakeworker" >&2
  exit 2
  ;;
esac
DEADLINES=prefill=$DP,decode=$DD

cd "$ROOT"
C="timeout 300 docker compose -f $COMPOSE"

# secs converts a k6 duration in s or m to seconds.
secs() { case $1 in *m) echo $((${1%m} * 60)) ;; *s) echo "${1%s}" ;; esac; }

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
    (cd experiments/k6 && k6 run -q -e MODE=warmup placement.js > /dev/null 2>&1)
    n=0
    for c in wpcp-ollama-a wpcp-ollama-b; do
      docker exec "$c" ollama ps 2>/dev/null | grep -q llama32 && n=$((n + 1))
    done
    [ "$n" -eq 2 ] && return 0
  done
  return 1
}

# proxy_env prints the compose variables of arm $1; least-in-flight placement in every arm.
proxy_env() {
  local common="SCORER=leastinflight SLOWDOWN= QUEUE=16 LIMIT_WINDOW=$WINDOW"
  case $1 in
  warmup | x) echo "$common LIMITER=static MAX_QUEUE_WAIT=$DD" ;;
  static) echo "$common LIMITER=static MAX_QUEUE_WAIT=$MQW" ;;
  gradient | smoke) echo "$common LIMITER=gradient MAX_QUEUE_WAIT=$MQW" ;;
  esac
}

# reset recreates the proxy (all of fakeworker) for arm $1 and waits until the pool is ready.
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

# load runs k6 for arm $1 into CSV $2, closed for warmup and x, else at a rate; warm $4, load $3.
load() {
  local mode=staged
  case $1 in warmup) mode=closed ;; x) mode=closed-staged ;; esac
  (cd experiments/k6 && K6_CSV_TIME_FORMAT=rfc3339_nano k6 run -q -e MODE=$mode -e VUS=4 \
    -e WARM_RATE="${WARM_RATE:-1}" -e WARM_DURATION="${4:-1s}" -e RATE="${RATE:-1}" -e DURATION="$3" \
    -e DEADLINE_PREFILL="$DP" -e DEADLINE_DECODE="$DD" \
    --out csv="$2" placement.js 2>&1 | grep -E "http_req_duration|http_req_failed|dropped")
}

# rows prints phase, class, value and status of every http_req_duration row of k6 CSV $1.
rows() {
  awk -F, 'function tag(k) { return match($col["extra_tags"], k "=[a-z]+") ? substr($col["extra_tags"], RSTART + length(k) + 1, RLENGTH - length(k) - 1) : "" }
    NR == 1 { for (i = 1; i <= NF; i++) col[$i] = i; next }
    $col["metric_name"] == "http_req_duration" { print tag("phase"), tag("class"), $col["metric_value"], $col["status"] }' "$1"
}

# p99 prints the nearest-rank p99 in ms of the load-phase 200s of class $2 in k6 CSV $1.
p99() {
  rows "$1" | awk -v c="$2" '$1 == "load" && $2 == c && $4 == 200 { print $3 }' | sort -n |
    awk '{ v[NR] = $1 } END { i = int(NR * 0.99); if (i < NR * 0.99) i++; printf "%d", v[i] }'
}

# warmed prints the fewest 200s of one class in the warm phase of k6 CSV $1.
warmed() {
  rows "$1" | awk '$1 == "warm" && $4 == 200 { n[$2]++ }
    END { m = n["prefill"] + 0; if (n["decode"] + 0 < m) m = n["decode"] + 0; print m }'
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
  go run ./experiments/k6/placement -duration "$dur" -deadline "$DEADLINES" -alone "$ALONE" "$@" |
    sed "s#$OUT/##" # file names only, so a log holds no local path
}

# one runs arm $1 as run $2, loaded for $3 after a warm phase of $4, and fails if invalid.
one() {
  local arm=$1 tag=$2 dur=$3 wdur=${4:-} stop="${TMPDIR:-/tmp}/wpcp-limit-$$-$2" since from in0=0 swapin=0 why="" n
  echo
  echo "######## run $tag $(date +%T)"
  [ -e "$OUT/STOP" ] && { echo "STOP: $OUT/STOP found"; return 1; }
  reset "$arm" || { echo "ABORT: pool not ready (live workers $(live))"; return 1; }
  echo "live workers $(live), proxy $(proxy_env "$arm")"
  [ -e "$OUT/STOP" ] && { echo "STOP: $OUT/STOP found"; return 1; }
  # A worker ejected while the proxy started would leave the load on one worker.
  [ "$(live)" -ge 2 ] || { echo "ABORT: live workers $(live) before the load"; return 1; }

  rm -f "$stop"
  # Diagnosis only: limit, queue and in-flight from the proxy, swap-in and worker CPU from the host.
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

  since=$(date -u +%s)
  from=$(date -u -d "@$((since + $(secs "${wdur:-0s}")))" +%FT%TZ) # start of the measured load
  load "$arm" "$OUT/run-$tag.csv" "$dur" "$wdur"
  # The stop file stays, so a logger that was stuck still ends when it moves again.
  touch "$stop"
  # A stuck logger must not hold the series: give the loggers 15 s, then go on without them.
  for _ in $(seq 15); do [ -z "$(jobs -rp)" ] && break; sleep 1; done

  $C logs wpcp > "$OUT/proxy-$tag.log" 2>&1
  ejects=$($C logs --since "$(date -u -d "@$since" +%FT%TZ)" wpcp 2>&1 | grep -c 'health: ejected')
  drops=$(dropped "$OUT/run-$tag.csv")
  [ "$POOL" = ollama ] && swapin=$(($(pswpin) - in0))
  if [ -n "$wdur" ]; then
    report "$dur" -phase load "$OUT/run-$tag.csv" | sed -n '5,9p'
    echo "limit changes in the load $($C logs --since "$from" wpcp 2>&1 | grep -c 'wpcp: limit ')," \
      "warm 200s of the scarcer class $(warmed "$OUT/run-$tag.csv")"
    echo "load from $from: $("$PYTHON" experiments/k6/limit/scripts/limits.py "$from" "$OUT/state-$tag.jsonl")"
    if [ "$arm" != x ] && [ "$(warmed "$OUT/run-$tag.csv")" -lt "$MIN_WARM" ]; then
      why="$why warm 200s under $MIN_WARM"
    fi
  else
    report "$dur" "$OUT/run-$tag.csv" | sed -n '5,9p'
  fi
  echo "run $tag: ejections $ejects, dropped iterations $drops, swap-in $swapin pages"
  [ "$ejects" -eq 0 ] || why="$why ejections $ejects"
  [ "$drops" -eq 0 ] || why="$why dropped iterations $drops"
  if [ "$SWAPIN_MAX" -gt 0 ] && [ "$swapin" -gt "$SWAPIN_MAX" ]; then
    why="$why swap-in $swapin pages"
  fi
  # A 504 ran into its deadline and only lowers X; any other error makes X invalid.
  if [ "$arm" = x ] && rows "$OUT/run-$tag.csv" | awk '$1 == "load" && $4 != 200 && $4 != 504' | grep -q .; then
    why="$why errors other than 504 in X"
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
# A pool left up keeps model file pages in the VM; starting it from down gives that memory back.
[ "$POOL" = ollama ] && $C down -t 0 > /dev/null 2>&1
env $(proxy_env x) $C up -d --no-build > /dev/null 2>&1

if [ "$WARMUP_DURATION" != 0 ]; then
  one warmup "warmup-$START" "$WARMUP_DURATION" || exit 1
fi
if [ -s "$OUT/params.txt" ]; then
  read -r X P99P P99D < <(awk '{ print $2, $4, $6 }' "$OUT/params.txt")
  echo "X and p99 from params.txt"
else
  one x x "$X_DURATION" "$X_WARM" || exit 1
  X=$(report "$X_DURATION" -phase load "$OUT/run-x.csv" | sed -n 's/.*: goodput \([0-9.]*\)\/s of.*/\1/p')
  P99P=$(p99 "$OUT/run-x.csv" prefill)
  P99D=$(p99 "$OUT/run-x.csv" decode)
fi
# Fixed before the first measured run: warm X/2, load 2X, max queue wait leaving each class its p99.
WARM_RATE=$(awk -v x="$X" 'BEGIN { printf "%.3f", x / 2 }')
RATE=$(awk -v x="$X" 'BEGIN { printf "%.3f", 2 * x }')
MQW_MS=$(awk -v p="$(secs "$DP")" -v d="$(secs "$DD")" -v pp="$P99P" -v pd="$P99D" -v s="$STEP_MS" \
  'BEGIN { a = p * 1000 - pp; b = d * 1000 - pd; m = a < b ? a : b; printf "%d", int(m / s) * s }')
if [ -z "$X" ] || [ "$MQW_MS" -le 0 ]; then
  echo "ABORT: X '$X', p99 prefill $P99P ms, decode $P99D ms leave no max queue wait"
  exit 1
fi
MQW=${MQW_MS}ms
echo
[ -s "$OUT/params.txt" ] ||
  echo "X $X p99_prefill_ms $P99P p99_decode_ms $P99D warm_rate $WARM_RATE rate $RATE mqw $MQW" \
    > "$OUT/params.txt"
echo "X $X/s, p99 of 200 in X: prefill $P99P ms, decode $P99D ms;" \
  "warm $WARM_RATE/s for $WARM, load $RATE/s for $DURATION, max queue wait $MQW, window $WINDOW"

i=$((START - 1))
for arm in $ARMS; do
  case $arm in
  static | gradient) i=$((i + 1)); one "$arm" "$i-$arm" "$DURATION" "$WARM" || break ;;
  smoke) one smoke smoke "$SMOKE_DURATION" "$SMOKE_WARM" || break ;;
  *) echo "$0: arm $arm, want static, gradient or smoke" >&2; exit 2 ;;
  esac
done

echo
echo "######## report $(date +%T)"
for arm in static gradient; do
  files=$(ls "$OUT"/run-*-"$arm".csv 2> /dev/null)
  [ -n "$files" ] && report "$DURATION" -phase load $files
done
files=$(ls "$OUT"/run-*-static.csv "$OUT"/run-*-gradient.csv 2> /dev/null | sort -V)
[ -n "$files" ] && report "$DURATION" -phase load -bins "$BIN" $files > "$OUT/bins.csv"
