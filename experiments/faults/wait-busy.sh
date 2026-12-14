#!/usr/bin/env bash
# Waits until a worker holds at least one request, read from the proxy's /debug/state.
# Only times a fault; a full worker is not asked for, as least-in-flight needs 3 requests for it.
# Gives up after BUSY_TIMEOUT seconds (default 600).
#
#   experiments/faults/wait-busy.sh a
set -euo pipefail

if [ $# -ne 1 ]; then
  echo "usage: $0 <worker-id>" >&2
  exit 2
fi
worker=$1
admin=${ADMIN:-http://127.0.0.1:9090}
end=$((SECONDS + ${BUSY_TIMEOUT:-600}))

while [ "$SECONDS" -lt "$end" ]; do
  if curl -s -m 1 "$admin/debug/state" |
    grep -q "\"id\":\"$worker\",\"live\":true,\"cap\":[0-9]*,\"in_flight\":[1-9]"; then
    exit 0
  fi
  sleep 0.1
done
echo "$0: worker $worker held no request within ${BUSY_TIMEOUT:-600} s" >&2
exit 1
