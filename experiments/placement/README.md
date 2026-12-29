# Experiment 3 — placement by class contention

The same load goes to a two-worker pool with the `contention` scorer and with `leastinflight`; nothing
else changes (design §5, §8). Settings, pass criteria and expectations were fixed on #24 before
measuring. Run on 2026-12-13, on the machine of `experiments/probe/README.md`; raw data in
`experiments/k6/results/`.

## Verdict

- **Main run (Ollama, calibrated table): pass.** Goodput is 0.280–0.281/s with `contention` and
  0.272–0.273/s with `leastinflight`, 3 runs each, no overlap. `decode` deadline misses fell from 10–11
  per run, about 6%, to 0, and `decode` p99 from at least 38.9 s to 10.6 s. `prefill` did not get worse.
- **Secondary run (fakeworker, perturbed table): fail, as predicted on #24.** `decode` p99 is
  1684–1688 ms with the perturbed table, 1660–1679 ms with `leastinflight` and 955 ms with the exact
  table. The perturbation flips the one choice this load tests.

The gain is in the `decode` tail. `contention` answered every request it was sent, so goodput could not
rise further. Capacity under `contention` was not measured.

## Slowdown table

From `wpcp calibrate` on one Ollama worker with the other stopped, 3 rounds of 20 requests per case,
second slot busy 80% of the time, timeout 180 s, no invalid request and no timeout
(`deploy/compose/slowdown-ollama.json`). Alone: `prefill` 4017 ms, `decode` 7710 ms.

| Running | next to it: `prefill` | next to it: `decode` |
|---|---|---|
| `prefill` | 2.00 | 4.44 |
| `decode` | 1.03 | 1.15 |

The pair totals the scorer compares are 4.00 for two `prefill`, 5.47 for one of each and 2.30 for two
`decode`, so it keeps the classes apart. A `decode` next to a `prefill` pays almost all of the mixed
pair, consistent with the worker serving prompt processing first.

## Setup

| | Ollama (main) | fakeworker (secondary) |
|---|---|---|
| Alone latency | `prefill` 4017 ms, `decode` 7710 ms | `prefill` 400 ms, `decode` 800 ms |
| Deadlines, 5× alone rounded up | 21 s, 39 s | 2 s, 4 s |
| Capacity X, `leastinflight`, 4 in flight | 0.350/s (210 of 210 200, 10 min) | 4.90/s |
| Load, 80% of X, open loop, classes in turn | 0.28/s | 3.92/s |
| Runs | 20 min, L C L C L C | 5 min, L T T′ three times |
| Judged on | goodput, all 3 runs above all 3 | `decode` p99, T′ below L and within the range of T |

L is `leastinflight`, C and T are `contention` with the table the workers follow, T′ is `contention` with
that table perturbed (`experiments/perturb`, factors 0.5–1.5). The secondary run is judged on `decode` p99
because a `decode` next to a `prefill` is slowed only 2.5× there, far from the 5× deadline, so goodput
ties. T uses the workers' own table, so it is a reference, not a result.

Limit 4, cap 2 per worker, maximum queue wait equal to the `decode` deadline, attempt timeout 100 ms below
the deadline, no failover. Numbers come from k6, which ran on the Windows host, not pinned to a core set.
`/debug/state`, sampled about once a second, shows only what shared a worker.

## Ollama

| Run | Scorer | Goodput | Sent | `decode` 504 | `decode` p50 / p95 / p99 | `prefill` p50 / p99 | `prefill` with `decode` on a worker |
|---|---|---|---|---|---|---|---|
| 1 | `leastinflight` | 0.272/s | 337 | 11 | 12.1 / ≥ 38.9 / ≥ 38.9 s | 5.4 / 6.2 s | 41% of samples |
| 2 | `contention` | 0.281/s | 337 | 0 | 10.0 / 10.2 / 10.6 s | 5.3 / 5.5 s | 0% |
| 3 | `leastinflight` | 0.273/s | 337 | 10 | 12.0 / ≥ 38.9 / ≥ 38.9 s | 5.4 / 5.9 s | 38% |
| 4 | `contention` | 0.281/s | 337 | 0 | 9.9 / 10.2 / 11.1 s | 5.3 / 5.6 s | 0% |
| 5 | `leastinflight` | 0.272/s | 337 | 11 | 12.1 / ≥ 38.9 / ≥ 38.9 s | 5.4 / 5.7 s | 41% |
| 6 | `contention` | 0.280/s | 336 | 0 | 9.9 / 10.0 / 10.5 s | 5.4 / 5.5 s | 0% |

`≥ 38.9` marks a 504 at that rank. The only failures were `decode` 504s. Over the three runs together,
p99 is at least 38.9 s against 10.6 s for `decode` and 5.8 s against 5.5 s for `prefill`. All
`contention` requests finished within 2× their alone latency; with `leastinflight` 82–83% of `decode`
did.

## fakeworker

| Runs | Config | Goodput | `decode` p99 | `prefill` p99 |
|---|---|---|---|---|
| 1, 4, 7 | `leastinflight` | 3.923/s | 1671, 1660, 1679 ms | 450 ms |
| 2, 5, 8 | `contention`, exact table | 3.920–3.923/s | 955 ms in each | 410 ms |
| 3, 6, 9 | `contention`, perturbed table | 3.920–3.923/s | 1688, 1688, 1684 ms | 450 ms |

Every request returned 200 in its deadline. The perturbed table ranks the mixed pair (2.07) below two
`decode` (3.26), so the scorer puts a `prefill` next to a `decode` in 68–69% of samples, against 49–53%
with `leastinflight`. That is the cost of a table wrong on the deciding choice, a far larger error than
`calibrate` makes: it was about 2% off on the fakeworker table with the second slot always busy.

## Limits

- **One load shape.** Arrivals are even and the classes alternate, so two `prefill` never overlapped
  and the `prefill` pair entry was never used. Bursty arrivals are not tested.
- **One model, two classes, two workers at cap 2.**
- `prefill` took about 5.3 s in the pool against 4.0 s in `calibrate`; the cause is not known.
- One table entry, `prefill` next to a running `decode`, was measured with the second slot busy 100% of
  the time instead of 80%. Its value, 1.03, leaves little for that to change.

## Validity

An Ollama run counts with no 502, no ejection, two live workers at the start and VM swap-in of at most
5000 pages. All six runs were finished before any was read.

| Run | 1 | 2 | 3 | 4 | 5 | 6 |
|---|---|---|---|---|---|---|
| VM swap-in, pages | 1085 | 719 | 684 | 793 | 341 | 242 |

Deviations:

- Run 4 was redone twice: the first try lost its end-of-run checks, the second went over the swap-in
  limit (16163 pages). Both are kept in `invalid/`.
- Runs 4–6 ran after a machine restart and a warm-up. `log-runs-4-6.txt` numbers them 1–3.
- Runs 1–3 have no per-minute swap log. The series script in the repository is a cleaned-up version of
  the one that ran.

## Files

In `experiments/k6/results/`: `run-<n>-<scorer>.csv.gz` and `x-leastinflight.csv.gz` (k6),
`state-<n>-<scorer>.jsonl.gz` (`/debug/state`), `log-runs-*.txt`, `hostmem-runs-*.txt`,
`vmswap-<n>-*.txt`; `fakeworker/` holds the secondary run. The series is
`experiments/k6/placement/scripts/series.sh`. To read a run again, gunzip its CSV and run
`go run ./experiments/k6/placement -duration 20m -deadline prefill=21s,decode=39s -alone prefill=4017ms,decode=7710ms <csv>`.
The report prints 0.1 s; the fakeworker p99 in ms was computed from the same CSV files.
