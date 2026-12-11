# Experiment 0 — probe

Experiment 0 measures Ollama directly, without the proxy (design §8). This file holds the setup and
the numbers; design.md §8 gets only the one-line verdict.

## Machine

- Windows 10, i7-11800H (8 cores, 16 threads), 7.7 GB RAM.
- Docker Desktop on WSL2 3.0.5, kernel 6.18.58.1. `.wslconfig`: `memory=4GB`, `swap=1GB`,
  `autoMemoryReclaim=gradual`.
- Ollama 0.40.21, image pinned by digest in `compose.yaml`.

## Core sets

As the VM reports it, vCPU `2k` and `2k+1` are siblings on core `k`. Hyper-V may still place a vCPU
on any physical core, and Windows runs on the same cores, so the isolation is measured in 0a, not
assumed.

| Set | Cores | `cpuset` | Use |
|---|---|---|---|
| A | 1–3 | `2-7` | Ollama A |
| B | 4–6 | `8-13` | Ollama B |
| C | 0, 7 | `0-1,14-15` | k6, proxy |

## Network faults

`tc netem` works inside a container with `NET_ADMIN`: `delay 100ms` raised the RTT to the gateway
from 0.6 ms to 100.4 ms, `loss 100%` dropped every packet. No toxiproxy needed.

## Model and worker settings

- `llama3.2:1b-instruct-q4_K_M` (1.2B, Q4_K_M, 808 MB). The default `llama3.2:1b` tag is Q8_0.
- `num_thread 6` through `Modelfile`. Without it Ollama starts 8 threads on the 6-vCPU set; with
  both workers busy, decode requests did not finish within 5 minutes. Dry run, A alone, 10
  requests per class, measured twice (the second time in alternating 6/3/6/3 blocks with the
  prompt store off): 3 threads were 64% slower on prefill and 27% on decode (52% and 19% the first
  time), over the 15% limit (design §8, Experiment 0 protocol), so 6 stays.
- `OLLAMA_NUM_PARALLEL=2`, `OLLAMA_KEEP_ALIVE=-1` so the model never unloads between runs.
- `LLAMA_ARG_CACHE_RAM=0`: the `llama-server` inside Ollama keeps past prompts in RAM by default,
  up to 8 GB. With a random prefix on every request it only grows: in one smoke run it reached 113
  prompts and 2.9 GB, filled the VM's swap and stalled the VM. With the variable set, the worker's
  log at model load reports the prompt store as disabled.

## Run

```
docker compose -f experiments/probe/compose.yaml up -d
docker compose -f experiments/probe/compose.yaml exec ollama-a ollama pull llama3.2:1b-instruct-q4_K_M
docker compose -f experiments/probe/compose.yaml exec ollama-a ollama create llama32-1b-q4-t6 -f /probe/Modelfile
```

Both workers share the `ollama-models` volume, so the pull and the create run once. After the first
request to each worker, check `threadpool init, n_threads = 6` in `docker compose logs`.

Every request carries a random prompt prefix (design §5): a repeated prompt reuses its stored
prefix and prefill drops from about 4 s to under 50 ms.

The runner writes one JSONL line per request and per case; the report prints per-round medians,
paging and the verdict:

```
go run ./experiments/probe/run -exp 0a -out 0a.jsonl
go run ./experiments/probe/run -exp 0b -rounds 5 -n 20 -out 0b.jsonl
go run ./experiments/probe/report -in 0a.jsonl
```

A client timeout does not leave work behind: a 2000-token decode cut off after 5 s logged
`cancel task`, and A's CPU was back under 0.1% at the next `docker stats` sample, about 2 s later.
The runner still checks that both workers are idle before every case.

0a moves B between core sets with `docker update --cpuset-cpus`, so its model stays loaded; B is
idle in the `alone` case. Stop B before 0b: `docker compose -f experiments/probe/compose.yaml stop ollama-b`.

## Measurement conditions

- Only Docker Desktop and the terminal open on Windows; laptop on AC, lid open.
- Sleep and hibernate off on AC for the run, back to their values after it (10 and 15 minutes on
  this laptop; read them first with `powercfg /query SCHEME_CURRENT SUB_SLEEP`):

  ```
  powercfg -change -standby-timeout-ac 0
  powercfg -change -hibernate-timeout-ac 0
  ```

- Unmeasured warm-up requests before each case: Windows keeps part of the VM's memory out of RAM
  and pages it back in under load.
- Windows `Pages Input/sec` and the VM's `pswpin` counter recorded for every case and reported next
  to the numbers, without a threshold.
- Every configuration repeated and reported with its spread; numbers are indicative, not exact.

## Setup observations (not results)

Single requests, worker timings from Ollama, before the measurement scripts exist. All taken with
the prompt store still on (see above), so memory pressure may have inflated them; they are kept
only as a record of the setup and are not compared with the results.

| Case | Prefill, 912 tokens | Decode, 200 tokens |
|---|---|---|
| A alone, one request at a time | 4.2 s | 8.4 s |
| A and B busy, each with one prefill and one decode | 5.0–5.3 s | 14.7–15.0 s generation, 20 s total |

- Memory: about 1.3–1.4 GB resident per worker; the rest of `docker stats` is file pages of the
  model. VM swap-in during the paired runs: 52–166 pages.
- Windows with only Docker and the terminal open: 1.3 GB available at idle, 0.8 GB minimum under
  load, `Pages Input/sec` peak 11 566.

## Results

Run on 2026-12-11 with the protocol in design §8. Raw lines and reports are in `results/`; the
reports regenerate from the JSONL with the report command above. Slowdowns are wall-clock medians
over the alone median of the same round; `>=` marks a lower bound from timeouts.

### 0a: core sets isolate the workers — pass

3 rounds, 10 requests per class per case.

| Class | cross set, per round | same set, per round |
|---|---|---|
| prefill | 1.31, 1.32, 1.30 | 2.21, 2.09, 2.32 |
| decode | 1.08, 1.14, 1.14 | >=7.06, >=7.37, >=7.47 (every request timed out) |

- Prefill is the clean evidence. Decode timed out on the same set, likely because two workers ran
  12 threads on 6 vCPUs, so its bound says more about oversubscription than about sharing.
- Isolation is not complete: on another core set, B still slows A's prefill by about 30% and its
  decode by 8–14%. Suspects: shared memory bandwidth and L3, and Hyper-V placing vCPUs on any
  physical core. Experiments 1 and 3 carry this contention between workers as background.
- No invalid request and no prompt reuse flag. Cpusets matched the plan in every case; VM swap-in
  37–106 pages per case.
- Windows paged heavily in rounds 1 and 2 (mean 283–6087 page-ins/s per case, peaks up to 92 195)
  and little in round 3 (mean 107–156); round 3's ratios match the other two.

### 0b: class pairs differ in cost — pass

5 rounds, 20 requests per case, B stopped.

| Entry | per round | range |
|---|---|---|
| s[p][p] | 1.99, 2.04, 1.98, 2.01, 1.97 | 1.97–2.04 |
| s[p][d] | 1.01, 1.05, 1.01, 1.04, 1.01 | 1.01–1.05 |
| s[d][p] | >=7.33, >=7.47, >=7.42, >=7.51, >=7.49 | lower bounds only |
| s[d][d] | 1.16, 1.18, 1.18, 1.19, 1.20 | 1.16–1.20 |
| p+p | 3.98, 4.09, 3.95, 4.02, 3.94 | 3.94–4.09 |
| p+d | >=8.34 to >=8.55 | at least 8.34 |
| d+d | 2.33, 2.36, 2.35, 2.38, 2.39 | 2.33–2.39 |

The lowest p+d bound lies above both same-class ranges, so p+d is apart from p+p and from d+d.
No invalid request and no prompt reuse flag; VM swap-in 8–185 pages per case.

### What the numbers say

- The pair signal is large. It is consistent with llama-server taking one prompt at a time and
  serving prompt processing first: a decode next to a prefill loop barely runs and times out,
  while a prefill next to a decode is not slowed (1.01). The mechanism is not established.
- Two prefills wait for each other: s[p][p] is about 2 on the wall clock, while Ollama's prompt
  time stays near the alone value because it leaves out the wait. Ollama's timings are kept for
  diagnosis only.
- A placement policy that follows this table keeps classes apart on a worker (p with p, d with d).
- s[d][p] was measured against a prefill loop that never pauses, the worst case. Under a real load
  decode runs in the gaps, so `calibrate` measures it at the served load (design §5); 7.3 is a
  lower bound for one extreme, not a table value.
