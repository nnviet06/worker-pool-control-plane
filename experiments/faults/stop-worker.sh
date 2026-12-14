#!/usr/bin/env bash
# Stops one worker container after a delay with docker stop -t 0: SIGTERM, then SIGKILL at once.
# With BUSY=<worker-id> it also waits, after the delay, until that worker holds a request.
# Prints the time the stop was sent (pass it to recovery -fault-at) and the time docker returned.
#
#   experiments/faults/stop-worker.sh fakeworker-a 10
set -euo pipefail

if [ $# -ne 2 ]; then
  echo "usage: $0 <container> <delay-seconds>" >&2
  exit 2
fi
container=$1
delay=$2

now() { date -u +%Y-%m-%dT%H:%M:%S.%NZ; }

sleep "$delay"
[ -z "${BUSY:-}" ] || "$(dirname "$0")/wait-busy.sh" "$BUSY"
sent=$(now)
docker stop -t 0 "$container" > /dev/null
done_at=$(now)
echo "fault-at $sent"
echo "stopped  $done_at"
