# Experiment 2b — gradient limiter against the static limit

A two-worker Ollama pool gets twice the load it can serve, mixed `prefill` and `decode`, once with
the static limit and once with the gradient limiter (design §4, §8). Plan and pass criteria were
fixed on #38 before any run. Run on 2026-12-15, on the machine of `experiments/probe/README.md`;
raw data in `experiments/k6/results/limit/ollama/`.

## Verdict

- **The gradient limiter loses on this pool.** Static kept goodput at 0.302–0.304/s (0.94X) in
  3 of 3 runs, gradient at 0.282–0.287/s (0.88X); every gradient run is below every static run,
  which is a loss by the criterion on #38, about 6% on the mean. Design §4 expected no gain on a
  pool with a known hard cap; the result is worse than flat.
- **It trades `prefill` for `decode`.** Gradient spent a quarter to two fifths of the load at limit
  3. Over three runs it had 14 `decode` 504s against 40 and 58 more `decode` 200s, but 123 fewer
  `prefill` 200s. Consistent with a limiter that backs off when RTT passes 1.5× the lone latency,
  while most of that slowdown still fits within the 5× deadlines: a slot left empty costs more
  requests in deadline than sharing it does.

## What is compared

| | Static | Gradient |
|---|---|---|
| Limit | 4, the sum of caps | between 2 and 4, starts at 4 |
| Limiter settings | none | tolerance 1.5, smoothing 0.2, window 5 min, 20 samples per class |
| Queue, max queue wait | 16, 2 s | 16, 2 s |
| Placement, cap per worker | least-in-flight, 2 | least-in-flight, 2 |

The limiter learns each class's lone latency (p10 of RTT over the window) and lowers the limit when
a class's RTT passes 1.5× of it. Only answered requests feed it; RTT excludes queue time.

## Setup

| | Ollama |
|---|---|
| Classes | `prefill` 4017 ms alone, `decode` 7710 ms alone (calibrate), sent in turn |
| Deadlines | 21 s and 39 s, 5× alone rounded up, as in experiment 3 |
| X | one closed loop, 4 in flight, static limit, 15 min, measured on requests started after minute 5: 0.322/s (193 of 193 200) |
| p99 in X → max queue wait | `prefill` 6.09 s, `decode` 36.96 s → min(21 − 6.09, 39 − 36.96) rounded down to 1 s = 2 s |
| Each run | proxy reset, 10 min at X/2 (0.161/s) so the limiter learns lone latency, then 20 min at 2X (0.644/s), open loop, measured |
| Runs | static, gradient, gradient, static, static, gradient, in two launches |

Numbers come from k6, load phase only: requests are tagged by phase, in X by their start time and
in the runs by k6 scenario. Limit changes come from the proxy log; time at each limit, the proxy
queue and per-worker classes from `/debug/state` once a second, for diagnosis only. The series
(`experiments/k6/limit/scripts/series.sh`) brings the pool down at the start of each launch, runs
an unmeasured 5-min closed loop, and before each run recreates the adapters and the proxy, loads
both models and waits until the machine settles.

## Runs

Every run sent 386 `decode` and 387 `prefill` in the load phase.

| Run | Arm | Goodput | 200 in deadline `decode` / `prefill` | `decode` 504 | `queue_wait` `decode` / `prefill` | Seconds at limit 4 / 3 / 2 | Limit changes |
|---|---|---|---|---|---|---|---|
| 1 | static | 0.302/s | 163 / 199 | 12 | 211 / 188 | 899 / 0 / 0 | 0 |
| 2 | gradient | 0.285/s | 192 / 150 | 1 | 193 / 237 | 601 / 295 / 0 | 130 |
| 3 | gradient | 0.282/s | 171 / 168 | 6 | 209 / 219 | 515 / 370 / 11 | 97 |
| 4 | static | 0.304/s | 165 / 200 | 13 | 208 / 187 | 893 / 0 / 0 | 0 |
| 5 | static | 0.302/s | 150 / 213 | 15 | 221 / 174 | 897 / 0 / 0 | 0 |
| 6 | gradient | 0.287/s | 173 / 171 | 7 | 206 / 216 | 673 / 221 / 0 | 112 |

No run had a `queue_full`. Latency of requests that ran, three runs per arm together:

| Arm | `decode` p50 | `decode` p95 | `decode` p99 | `prefill` p50 | `prefill` p99 |
|---|---|---|---|---|---|
| static | 20.2–21.1 s | ≥ 39.0 s | ≥ 39.0 s (518 requests) | 6.7 s | 8.9 s (612 requests) |
| gradient | 16.7–19.3 s | 31.6–35.2 s | ≥ 39.0 s (550 requests) | 6.3–6.7 s | 11.6 s (489 requests) |

`≥ 39.0` marks a 504 at that rank. With static the pool was full in 876–882 of about 895 sampled
seconds and a worker held a `prefill` and a `decode` together for 855–920 worker-seconds (two
workers, so up to about 1790); with gradient the pool was full in 489–645 s and the pair count was
551–676. A gradient smoke run before run 1 (5 min of load, not measured) spent 175 of 231 s at
limit 3 with 0.277/s.

## Validity

A run counts with no ejection, no dropped iteration, VM swap-in at most 5000 pages from the start
of its warm phase to the end of its load, and at least 20 warm-phase 200s of each class. X counts
with no error other than a 504 in its measured part. All six runs and X qualified; no run was
redone.

| Run | Settle wait | VM swap-in | Lowest host memory |
|---|---|---|---|
| warm-up, launch 1, not measured | 95 s | 528 pages | 859 MB |
| X | 34 s | 1246 pages | 1338 MB |
| smoke, not measured | 34 s | 726 pages | 1449 MB |
| 1 static | 34 s | 1079 pages | 1063 MB |
| 2 gradient | 34 s | 746 pages | 1289 MB |
| warm-up, launch 2, not measured | 154 s | 2941 pages | 1302 MB |
| 3 gradient | 35 s | 3611 pages | 1218 MB |
| 4 static | 34 s | 1110 pages | 1362 MB |
| 5 static | 35 s | 805 pages | 1389 MB |
| 6 gradient | 35 s | 581 pages | 1164 MB |

Every run had 48 warm-phase 200s of the scarcer class. The swap-in of run 3 was 528 pages in its
first minute, then 30–210 pages a minute to the end, with no burst.

Deviations:

- X was invalid twice before any measured run, each time on one `decode` 504 at 38.9 s under the
  plan's rule "a non-200 in X". The first attempt measured right after the warm-up; the second
  added 5 min of unmeasured load as a second k6 scenario, which briefly put up to 8 requests on the
  cap-4 pool while the first scenario's requests finished and raised the `prefill` p99 to 19.5 s.
  Three changes followed: a 504 in X only lowers X, other errors still make it invalid; X is one
  15-min closed loop measured after minute 5, against the plan's 10 min; each launch starts with
  the pool down and a 5-min unmeasured warm-up. The warm-phase 200 rule does not apply to X. Both
  attempts are kept under `invalid-x-1/` and `invalid-x-2/`. In the valid X the only 504 fell in
  its warm phase.
- Max queue wait came to 2 s, because the `decode` p99 in X (36.96 s) left 2.04 s of its 39 s.
  Most requests above capacity were rejected as `queue_wait`, in both arms alike.
- In the runs, warm-phase requests still running when the load starts share the first seconds of
  the load phase; they count in the warm phase, the same in both arms.
- Launch 2 read X, p99 and max queue wait from launch 1's `params.txt`.
- All runs and X used commit `e348cb0` with the uncommitted series and k6 changes listed in
  `commit.txt`; the same changes were committed with these results.
- fakeworker ran once per arm as a smoke test, at commit `bf8a50c` before the X changes: X
  4.917/s, both arms 4.983/s, gradient at limit 4 for 93 of 95 s. Its data was not kept.

## Files

`run-<n>-<arm>.csv.gz`, `run-x.csv.gz`, `run-smoke.csv.gz`, `run-warmup-<launch>.csv.gz` (k6, only
the rows the report reads), `bins.csv` (goodput per 30 s of finish time, load phase),
`params.txt` (X, p99, rates, max queue wait), `state.jsonl.gz` (proxy `/debug/state` each second),
`proxy.txt` (proxy log, one limit change per line), `log.txt`, `commit.txt`, `hostmem.txt`,
`vmswap.txt`, `cpu.txt.gz`; `invalid-x-1/` and `invalid-x-2/` hold the two invalid X attempts. To
read a run again, gunzip its CSV and run
`go run ./experiments/k6/placement -duration 20m -deadline prefill=21s,decode=39s -alone prefill=4017ms,decode=7710ms -phase load <csv>`.
