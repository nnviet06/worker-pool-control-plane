# Experiment 1 — a worker dies under load

Worker a of a two-worker pool is stopped or cut off while it serves requests safe to fail over
(design §6, §8). Plan and pass criteria were fixed on #23 before any run. Run on 2026-12-14, on the
machine of `experiments/probe/README.md`; raw data in `experiments/k6/results/failover/`.

## Verdict

- **Ollama passes for the three cases tried, not in general.** All 26 safe requests in flight at the
  fault returned 200 within their deadline, in 20 valid runs. The fault always hit one of three
  points of a fixed arrival schedule; a `decode` that has run longer, then runs again next to a
  `prefill`, is not covered.
- **fakeworker passes.** 6 of 6 runs, every request 200, goodput back within 2.0 s (limit 3 s).

## Setup

| | Ollama | fakeworker |
|---|---|---|
| Load | `placement.js` `MODE=rate SAFE=true`, `prefill` and `decode` in turn, 0.163/s for 5 min | `worker-death.js`, 6/s for 30 s |
| Deadlines | `prefill` 21 s, `decode` 39 s | goodput within 5 s |
| Fault | 120 s in, once a holds a request | 10 s in |
| Runs | 10 process stops of Ollama a, 10 network cuts of adapter a, in turn | 3 of each, in turn |

Proxy: probes every 500 ms, 400 ms timeout, ejection after 3 failures (about 1.9 s for a worker
that stops answering), `-attempt-timeout=30s`, failover budget floor 4. Before each run the series
(`experiments/k6/recovery/scripts/series.sh`) recreates adapter a and the proxy, and Ollama a
after a stop, loads both models, and waits until the machine settles.

The load is 70% of `X₁` = 0.233/s, one Ollama worker with b stopped and 2 requests in flight for
10 min (140 requests, all 200), so b alone carries it after the fault. Numbers come from k6;
ejection times come from the proxy log.

## Ollama

| Fault | In flight at the fault | 200 within deadline | Slowest `decode` | Slowest `prefill` | Non-200 in the runs |
|---|---|---|---|---|---|
| stop | 15 (10 `decode`, 5 `prefill`) | 15 | 16.7 s | 4.8 s | 0 of 490 |
| cut | 11 (10 `decode`, 1 `prefill`) | 11 | 20.8 s | 7.1 s | 0 of 490 |

The 26 requests are three repeated cases, not 26 samples:

| Request in flight | Runs | Run time at the fault | Total |
|---|---|---|---|
| `decode` | stop 1, 5, 13, 15, 19 | 3.6–3.7 s | 16.2–16.7 s |
| `decode` | cut 2–18, even | 5.0–5.3 s | 19.1–20.8 s |
| `decode` and `prefill` | stop 3, 7, 9, 11, 17; cut 20 | 6.2–6.5 s and 0.1–0.4 s | 12.0–13.5 s and 4.4–7.1 s |

After the fault a moved `decode` took 12.5–13.1 s more after a stop and 14.0–15.7 s after a cut.
The gap is close to the time to eject a, consistent with a request on a cut-off worker waiting until
ejection hands it to failover. `recovery` cannot read goodput in 1-s bins at 0.16/s, as planned.

## fakeworker

| Run | 1 stop | 2 cut | 3 stop | 4 cut | 5 stop | 6 cut |
|---|---|---|---|---|---|---|
| 200 | 180/180 | 181/181 | 180/180 | 181/181 | 181/181 | 181/181 |
| Goodput back after | 0 s | 0.73 s | 0 s | 1.39 s | 0 s | 1.99 s |

## Detection

From `fault-at` to the proxy log line `health: ejected a`, 1-s resolution.

| Pool | Fault | Ejected after | Started before ejection | 200 |
|---|---|---|---|---|
| Ollama | stop | 0.9–3.0 s | 1 | 1 |
| Ollama | cut | 1.0–2.8 s | 9 | 9 |
| fakeworker | stop | 0.0–1.2 s | 15 | 15 |
| fakeworker | cut | 1.0–2.7 s | 42 | 42 |

On fakeworker a stop is caught through failed requests, a cut only through probes. On Ollama a stop
is not caught faster, consistent with almost no request reaching a stopped worker at 0.16/s. The 10
Ollama requests started before ejection ran as long as alone, consistent with going straight to b,
so the loss before ejection (design §6) was not exercised there.

## Validity

A run counts with every request before the fault 200, one ejection during the load and only of a,
and VM swap-in at most 5000 pages (Ollama: 150–2292). Deviations, all on machine conditions:

- Run 8 first try was invalid: the recreated proxy ejected a while it was starting, before the load.
  The series now counts ejections during the load only. One of the two redos for the cut; in
  `invalid/`.
- Runs 1–10 started with at least 1200 MB free on the host, runs 11–20 with 1000 MB.
- The series stopped twice before any load, at runs 11 and 13; before run 13 the pool was brought
  down and up again.
- Every run reports the same commit with `placement.js` and `series.sh` changed; runs 8–20 used the
  narrower ejection count.

## Files

Per pool: `run-<n>-<fault>.csv.gz` (k6), `faults.txt` (`fault-at` and when it took effect),
`proxy.txt`, `commit.txt`; Ollama also `log.txt` (series output), `vmswap.txt`, `x1.csv.gz`;
fakeworker also `summaries.txt`. To read a run again, gunzip its CSV and run
`go run ./experiments/k6/recovery -in <csv> -fault-at <fault-at> -deadline 39s`.
