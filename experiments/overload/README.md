# Experiment 2a — admission control under overload

A two-worker pool gets 3× the load it can serve, once with admission control and once without
(design §4, §8). Plan and pass criteria were fixed on #35 before any run. Run on 2026-12-14, on
the machine of `experiments/probe/README.md`; raw data in `experiments/k6/results/overload/`.

## Verdict

- **Admission keeps goodput at capacity; pass-through collapses.** fakeworker, 3 runs per arm:
  admission 6.68/s (1.01X) in every run, pass-through 0.053/s (0.008X) with 99.7% client timeouts.
  Ollama, 1 run per arm: 0.367/s (1.04X) against 0.017/s (0.05X) with 98.4% client timeouts. All 8
  runs meet the criterion of their arm.
- **Admitted requests finish close to the deadline.** Median latency of a 200 is 1.9 s of 2 s on
  fakeworker and 19.8 s of 21 s on Ollama. Max queue wait is the deadline minus the p99 service
  time, so an admitted request may wait almost all its slack. Admission protects goodput, not
  latency.

## What is compared

| | Admission | Pass-through |
|---|---|---|
| Deadline | sent by the client (`X-Wpcp-Deadline-Ms`), attempt timeout 100 ms below it | not sent; proxy default 1 h |
| Queue | 16 | 1000000 |
| Max queue wait | deadline − p99 of 200 in the X run, rounded down | off |
| Cap per worker | 2 | 2 |
| Client timeout | deadline + 1 s, so a 503 or 504 arrives first | deadline |

In both arms a client that gives up leaves the queue and cancels its worker call, as with any Go
proxy. The proxy-side deadline drop and the client leaving at its deadline remove the same requests,
so the comparison is a bounded queue with a max queue wait against neither.

## Setup

| | fakeworker | Ollama |
|---|---|---|
| Class | `prefill`, 400 ms alone | `prefill`, 4017 ms alone (calibrate) |
| Deadline | 2 s | 21 s, as in experiment 3 |
| X | closed loop, 4 in flight, 2 min: 6.633/s (796 of 796 200) | 4 in flight, 10 min: 0.353/s (212 of 212 200) |
| p99 in X → max queue wait | 610 ms → 1.3 s | 11.88 s → 9 s |
| Offered load (3X) | 19.9/s, open loop, 5 min | 1.059/s, open loop, 10 min |
| Runs | admission, pass-through, in turn, 3 of each | 1 of each, after a warm-up and a smoke run |

Both deadlines are 5× the alone latency, rounded up. Under overload both slots of a worker stay
full, so a request runs next to another `prefill`: 600 ms on fakeworker (its table slows a pair
1.5×) and about 11.5 s on Ollama, the deadline about 3.3× and 1.8× of that. Numbers come from k6;
the proxy state, worker CPU and memory files are for diagnosis only. The series
(`experiments/k6/overload/scripts/series.sh`) recreates the proxy before each run, and on Ollama
also loads both models and waits until the machine settles.

## fakeworker

| Run | Arm | Sent | 200 in deadline | Goodput | Rejected | Client timeouts | p50 / p99 of 200 |
|---|---|---|---|---|---|---|---|
| 1 | admission | 5970 | 2005 | 6.683/s | 2237 `queue_full`, 1728 `queue_wait` | 0 | 1.9 / 1.9 s |
| 2 | pass-through | 5970 | 16 | 0.053/s | 0 | 5954 | 1.0 / 1.8 s |
| 3 | admission | 5970 | 2004 | 6.680/s | 2236 `queue_full`, 1730 `queue_wait` | 0 | 1.9 / 1.9 s |
| 4 | pass-through | 5970 | 16 | 0.053/s | 0 | 5954 | 1.0 / 1.8 s |
| 5 | admission | 5970 | 2004 | 6.680/s | 2236 `queue_full`, 1730 `queue_wait` | 0 | 1.9 / 1.9 s |
| 6 | pass-through | 5970 | 16 | 0.053/s | 0 | 5954 | 1.0 / 1.8 s |

No admission run had a 504. In every pass-through run the 16 requests in deadline all finished in
the first 3 s; goodput stayed 0 for the rest of the run, with up to 36 requests queued.

## Ollama

| Arm | Sent | 200 in deadline | Goodput | Rejected | Client timeouts | p50 / p99 of 200 |
|---|---|---|---|---|---|---|
| admission | 636 | 220 | 0.367/s | 416 `queue_wait` | 0 | 19.8 / 20.4 s |
| pass-through | 636 | 10 | 0.017/s | 0 | 626 | 11.6 / 19.0 s |

No 504. Admission goodput stayed between 0.1 and 0.4/s in every 10-s bin. The queue held at most
10 requests, so it never filled and every rejection was `queue_wait`. Pass-through served its 10
requests in the first 30 s and none after, with up to 19 requests queued. Both Ollama workers were
back under 1% CPU within seconds after the pass-through run.

## Validity

A run counts with no ejection during the load, no dropped iteration, every request 200 in X, and on
Ollama VM swap-in at most 5000 pages. All runs qualified; no run was redone.

| Ollama run | Settle wait | VM swap-in | Lowest host memory |
|---|---|---|---|
| warm-up, 5 min, not measured | 126 s | 131 pages | 858 MB |
| X | 156 s | 575 pages | 996 MB |
| smoke, pass-through, 3 min, not measured | 369 s | 706 pages | 1146 MB |
| admission | 186 s | 968 pages | 1000 MB |
| pass-through | 187 s | 996 pages | 1024 MB |

Deviations:

- The first fakeworker launch passed one arm only and kept no log; it stopped after X and one
  admission run. Its data was discarded unread and the series was run again from the start.
- Ollama ran in two launches after a machine restart: warm-up, X and the smoke run first, then
  admission and pass-through with X and p99 taken from the first launch.
- The fakeworker runs are nearly identical because its service time is fixed; three runs show the
  result repeats, not how much it varies. Ollama has one run per arm.
- During the first 5 min of X on Ollama the host read 5–10k pages/s from disk while VM swap-in
  stayed low; mean latency was 11.44 s then and 11.42 s after, so X is kept.
- A `prefill` next to another `prefill` took about 11.5 s, 2.85× alone, against 2.0× in the
  calibrate table; consistent with the slower `prefill` in the pool noted in experiment 3, cause
  unknown.

## Files

Per pool: `run-<n>-<arm>.csv.gz` and `run-x.csv.gz` (k6, only the rows the report reads),
`bins.csv` (goodput per bin of finish time), `params.txt` (X, p99, rate, max queue wait),
`state.jsonl.gz` (proxy `/debug/state` each second), `proxy.txt`, `log.txt`, `commit.txt`; Ollama
also `run-warmup.csv.gz`, `run-smoke.csv.gz`, `hostmem.txt`, `vmswap.txt`, `cpu.txt.gz`. To read a
run again, gunzip its CSV and run
`go run ./experiments/k6/placement -duration 10m -deadline prefill=21s -alone prefill=4017ms <csv>`.
