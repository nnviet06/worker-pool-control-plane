# Fault scripts

Two ways to take a worker out of the Compose pool for experiment 1 (design §7, §8). Both run from the
repository root against a running pool, wait a given number of seconds, inject the fault, and print
the time it was sent as `fault-at`.

| Script | Fault | What the proxy sees |
|---|---|---|
| `stop-worker.sh <container> <delay>` | process stop: `docker stop -t 0` | requests fail at once with a transport error |
| `cut-network.sh <container> <delay>` | network partition: every packet the worker sends is dropped | requests hang until ejection or `attempt_timeout` |

fakeworker also stops on `POST /die`, which `worker-death.js` sends itself when `FAULT` is not set.

With `BUSY=<worker-id>`, both scripts also wait, after the delay, until that worker holds at least
one request (`wait-busy.sh`, which reads the proxy's `/debug/state`), so the fault hits requests in
flight. The proxy's state times the fault only; no number in a result comes from it.

## Run with load

```
docker compose -f deploy/compose/compose.yaml up -d
experiments/faults/cut-network.sh fakeworker-a 10 &
K6_CSV_TIME_FORMAT=rfc3339_nano k6 run --out csv=run.csv -e RATE=6 -e DURATION=30s -e FAULT=none \
  experiments/k6/worker-death.js
go run ./experiments/k6/recovery -in run.csv -fault-at <fault-at> > series.csv
```

`recovery` writes goodput per second to stdout, and to stderr the recovery time and the requests
around the fault: those that finished before it, those in flight at it, and every non-200 after it
by status and reason. `K6_CSV_TIME_FORMAT=rfc3339_nano` makes a request's start, its end minus its
duration, exact to the millisecond. `RATE=6` keeps the load below one fakeworker (200 ms, cap 2:
10 per second), so the remaining worker can carry it.

`FAULT=none` sends load only, so the script is the only fault. Recreate the pool before the next run
(`docker compose down`, then `up -d`): a stopped worker has no restart policy, and a cut lasts until
the worker container stops.

## How the cut works

`cut-network.sh` builds the `netem` target of `deploy/compose/Dockerfile` (alpine with `tc`) when
the `wpcp-netem` image is missing, and starts it as a helper in the worker's network namespace
(`--network container:<worker>`). Only the helper gets `NET_ADMIN`; the worker image needs neither
`tc` nor extra capabilities. At the fault time it runs `tc qdisc add dev eth0 root netem loss 100%`
through `docker exec` (about 0.2 s between `fault-at` and `cut`), then removes the helper. The qdisc
stays on the worker's interface.

Dropping what the worker sends is enough: requests and probes reach it, but no answer comes back, so
both sides of the connection hang. The script refuses a worker on more than one network, where
cutting `eth0` would not cut it off.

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
