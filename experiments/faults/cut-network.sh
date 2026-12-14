#!/usr/bin/env bash
# Cuts one worker container off the network after a delay: netem drops every packet it sends, so
# requests to it hang instead of failing. tc runs in the worker's network namespace from a helper
# container, so the worker needs neither tc nor NET_ADMIN. Lasts until the worker container stops.
# Prints the time the cut was sent (pass it to recovery -fault-at) and the time it was in place.
#
#   experiments/faults/cut-network.sh fakeworker-a 10
set -euo pipefail

if [ $# -ne 2 ]; then
  echo "usage: $0 <container> <delay-seconds>" >&2
  exit 2
fi
container=$1
delay=$2
helper="wpcp-netem-$container"

now() { date -u +%Y-%m-%dT%H:%M:%S.%NZ; }

# Cutting eth0 cuts the worker off only when it is on one network.
networks=$(docker inspect -f '{{len .NetworkSettings.Networks}}' "$container")
if [ "$networks" != 1 ]; then
  echo "$0: $container is on $networks networks, want 1" >&2
  exit 1
fi

root=$(cd "$(dirname "$0")/../.." && pwd)
docker build -q --target netem -t wpcp-netem -f "$root/deploy/compose/Dockerfile" "$root" > /dev/null
# Started before the delay, so the cut costs one docker exec instead of a container start.
docker run -d --rm --name "$helper" --network "container:$container" --cap-add NET_ADMIN \
  wpcp-netem sleep infinity > /dev/null
trap 'docker rm -f "$helper" > /dev/null' EXIT
docker exec "$helper" ip link show eth0 > /dev/null

sleep "$delay"
sent=$(now)
docker exec "$helper" tc qdisc add dev eth0 root netem loss 100%
done_at=$(now)
echo "fault-at $sent"
echo "cut      $done_at"
