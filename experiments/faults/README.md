# Fault scripts

Two scripts take a worker out of the Compose pool for experiment 1 (design §7, §8). Run them from the
repository root against a running pool. Each waits a given number of seconds, injects the fault and prints
its time as `fault-at`.

| Script | Fault | What the proxy sees |
|---|---|---|
| `stop-worker.sh <container> <delay>` | process stop: `docker stop -t 0` | requests fail at once with a transport error |
| `cut-network.sh <container> <delay>` | network partition: every packet the worker sends is dropped | requests hang until ejection or `attempt_timeout` |

fakeworker also stops on `POST /die`, which `worker-death.js` sends itself when `FAULT` is not set.

With `BUSY=<worker-id>`, both also wait until that worker holds a request (`wait-busy.sh`, from
`/debug/state`), so the fault hits requests in flight. No number in a result comes from that state.

## Run with load

```
docker compose -f deploy/compose/compose.yaml up -d
experiments/faults/cut-network.sh fakeworker-a 10 &
K6_CSV_TIME_FORMAT=rfc3339_nano k6 run --out csv=run.csv -e RATE=6 -e DURATION=30s -e FAULT=none \
  experiments/k6/worker-death.js
go run ./experiments/k6/recovery -in run.csv -fault-at <fault-at> > series.csv
```

`recovery` writes goodput per second to stdout. To stderr it writes the recovery time and the requests
around the fault: finished before it, in flight at it, and every non-200 after it by status and reason.
`K6_CSV_TIME_FORMAT=rfc3339_nano` gives request starts to the millisecond. `RATE=6` is below what one
fakeworker can serve (10 per second), so the remaining worker can carry it.

`FAULT=none` sends load only, so the script is the only fault. Recreate the pool before the next run
(`docker compose down`, then `up -d`): a stopped worker has no restart policy, and a cut lasts until
the worker container stops.

## How the cut works

`cut-network.sh` starts a helper container in the worker's network namespace
(`--network container:<worker>`), from the `netem` target of `deploy/compose/Dockerfile`, built when the
`wpcp-netem` image is missing. Only the helper gets `NET_ADMIN`. At the fault time it runs
`tc qdisc add dev eth0 root netem loss 100%` (about 0.2 s between `fault-at` and `cut`) and is then
removed; the rule stays on the worker's interface.

Dropping what the worker sends is enough: requests and probes reach it, but no answer comes back. The
script refuses a worker on more than one network, where cutting `eth0` would not cut it off.

## Expected

- After a process stop, the proxy log shows Docker DNS resolve errors for the stopped worker; they are
  expected.
- After a cut, the worker is ejected by its health probes, within about
  `eject_after × health-interval + probe-timeout` (1.7 s with the defaults). This holds only while
  `attempt_timeout` is longer (design §6).
- The ejected worker is never re-admitted while cut: only a passing probe re-admits.

Checked on the fakeworker pool at 10 requests per second, worker a cut at 10 s, 3 runs: 100%
success, one ejection per run, logged within 2 s of the cut (the proxy log has one-second
resolution). The slowest served request took 1.7–1.9 s.
