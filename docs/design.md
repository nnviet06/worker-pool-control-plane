# worker-pool-control-plane — design

`worker-pool-control-plane` (binary: `wpcp`) is a Go proxy in front of a small pool of slow, expensive
workers. Under overload it rejects fast instead of letting everything time out. When a worker dies, the
requests that are safe to move are moved. The client keeps the worker's API: it sends the worker's
request and gets the worker's response or an error.

This document says what the proxy is and why. Progress is in [roadmap.md](roadmap.md).

---

## 0. System overview

```mermaid
flowchart TB
    k6["k6<br/>load generator, source of every client-side number"] -- HTTP --> ingress
    subgraph wpcp
        ingress["ingress :8080"] --> admission["admission<br/>limiter + bounded queue"]
        admission --> placement["placement<br/>P2C over a pluggable Scorer"]
        placement --> failover["health / failover"]
        failover --> grpc["gRPC client"]
        discovery["discovery<br/>static list or Kubernetes EndpointSlice"]
        admin["admin :9090<br/>/metrics, /debug/state"]
        otel["OTel exporter"]
    end
    grpc -- gRPC --> A["worker A<br/>fakeworker or Ollama adapter"]
    grpc -- gRPC --> B["worker B<br/>fakeworker or Ollama adapter"]
    faults["fault injection<br/>process stop, network partition"] -.-> A
    faults -.-> B
    otel --> tempo["Tempo"]
    prom["Prometheus"] -- scrape --> admin
    prom --> grafana["Grafana<br/>dashboards only"]
```

### Runtime environments

| Environment | Purpose | Experiments? |
|---|---|---|
| Docker Compose | development, fault injection, all experiments | yes, every number comes from here |
| kind (local Kubernetes) | proves EndpointSlice discovery | no, the laptop cannot also run a real worker |

### Role of each external system

**k6** generates the load and is the source of every client-side number, read from its CSV by the
report tools under `experiments/k6/`. Experiment 0 and `calibrate` measure the worker itself, with
wall-clock latency from their own client. No published number comes from the proxy's metrics.

**Prometheus** and **Grafana** show the inside of a running proxy: limit, queue, requests per worker and
class, rejections. The admin port serves `/metrics` for them and `/debug/state`, a JSON dump of the same
state for debugging without them. They start with the `observability` Compose profile and are off during
measured runs, so they take no CPU from the workers.

**OpenTelemetry** traces one request at a time to Tempo. `-otlp-endpoint` turns it on; it is off by
default and during measured runs. A request refused with 400 or 413 has no trace.

| Span | Covers |
|---|---|
| `wpcp.request` | the whole request: class, deadline, rejection reason |
| `queue.wait` | admission to a reserved slot or a rejection, again after a failover |
| `placement.pick` | the candidates, their scores and the choice |
| `attempt` | one call to one worker and its outcome |

**Kubernetes** is one source of workers (`-discovery kubernetes`; the default, `static`, reads
`-workers`). The proxy watches the EndpointSlices of one Service in its namespace (`-k8s-service`, port
name `-k8s-port`). A worker is a ready IPv4 endpoint named after its pod, so a replaced pod joins as a
new worker. `make kind-up` starts a cluster with the proxy and two fakeworkers.

---

## 1. Problem and non-goals

### Target worker

1. **Slow and expensive per request.** Hundreds of milliseconds to tens of seconds, so rejecting one
   request early is cheaper than letting ten time out.
2. **Hard concurrency cap.** Past N requests it queues internally or falls over.
3. **Contention inside a worker.** Requests on one worker slow each other, and by how much depends on
   *which* requests share it.
4. **Can die.** Process crash, host loss, network partition.

The main target is self-hosted inference (Ollama, vLLM, TGI). A headless browser, ffmpeg or OCR pool
fits too.

### What the proxy is not

- **Not a message queue.** The queue is bounded and in memory. A request that cannot be served soon is
  rejected, not stored.
- **Not exactly-once.** A failed-over request may have started on the dead worker. The client decides
  whether a second start is acceptable, with `X-Wpcp-Safe-To-Failover`.
- **Not a fairness layer between callers.** Admission treats every caller the same.
- **Not a Kubernetes controller.** No CRD, no operator, no reconciliation.
- **Not highly available itself in v1.** One process, no state shared between replicas.
- **Not a service mesh.** Envoy already has adaptive concurrency, pending-request limits, least-request
  P2C and outlier detection. It scores a host by one number, its requests in flight or a load the backend
  reports through ORCA, so it cannot express that some *pairs* of classes contend more than others. This
  proxy rebuilds the subset a small pool needs and adds that signal. Experiment 3 measures whether it
  helps.

---

## 2. Request lifecycle

```mermaid
flowchart LR
    client([client]) --> admit{"1 admit?"}
    admit -- "below limit" --> pick["3 pick worker"]
    admit -- "over limit" --> wait["2 wait in queue"]
    wait --> pick
    pick --> send["4 send"]
    send --> done([response])
    send -- "worker fails, safe to move" --> wait
    admit -. "queue full, no live worker" .-> r503[["503"]]
    wait -. "waited too long, deadline expired, no live worker" .-> r503
    pick -. "no live worker" .-> r503
    send -. "failover budget spent" .-> r503
```

1. **Admit, queue or reject.** With no live worker the request is rejected (`no_worker`). Below the limit
   it goes to placement. At the limit it waits, and if the queue is full it is rejected.
2. **Wait.** FIFO, except that a failed-over request, or an admitted one whose reservation failed twice
   (§3), goes to the head. A request is dropped when it waits past the maximum, its deadline expires, or
   no worker is live.
3. **Pick a worker.** Placement compares two random live workers with the configured scorer and reserves
   a slot on the better one atomically (§3).
4. **Send and watch.** The request goes out over gRPC with its absolute deadline and an
   `attempt_timeout`, normally shorter, so that a stalled attempt is noticed while there is still time to
   move the request. Failover is triggered by:
   - a transport error or `attempt_timeout` on this request;
   - ejection of the worker while the request runs. The call is cancelled and its slot released.

   A flagged request within the retry budget goes back to the head of the queue with its remaining
   deadline, at most once. Any other gets an error. A request whose own deadline has passed is not moved,
   because the queue would only drop it.

### Headers on the ingress side

| Header | Meaning | Default |
|---|---|---|
| `X-Wpcp-Class` | request class, for scoring and per-class accounting | `default` |
| `X-Wpcp-Deadline-Ms` | budget for the whole request, from arrival | per class |
| `X-Wpcp-Attempt-Timeout-Ms` | budget for one attempt on one worker | per class |
| `X-Wpcp-Safe-To-Failover` | `true` if the request may be started twice | `false` |

Only the client knows whether a second start is safe, so adapters do not override that header in v1.

Defaults come from `-deadline` and `-attempt-timeout`, or per class from `-class-deadline` and
`-class-attempt-timeout` (`prefill=21s,decode=39s`). The attempt timeout must be below the deadline: the
proxy does not start with a class that breaks this, and a client that sends such a pair gets 400. If a
client sends only a deadline shorter than the default attempt timeout, the attempt runs until that
deadline and only failover on `attempt_timeout` is lost.

| Status | When |
|---|---|
| 503 | not served; `X-Wpcp-Reason` is `queue_full`, `queue_wait`, `deadline`, `no_worker` or `failover_budget` |
| 502 | worker error, transport error or ejection, not failed over |
| 504 | the attempt timed out, not failed over |

### Deadline propagation

The deadline is fixed at arrival as an absolute instant and sent to the worker in the request body (§7).
Each attempt's gRPC deadline is `min(attempt_timeout, remaining budget)`. A request with less budget left
than the send floor is dropped in the queue, since no worker would finish it in time. Predicting whether
a given worker can finish in time is deferred to v2.

---

## 3. Control-plane state

The four decisions above are plain conditionals over five pieces of state, all in memory.

| State | Written by | Read by | Guard |
|---|---|---|---|
| worker set | discovery | placement, health checker | copied on write, read without a lock |
| admission limit | limiter, on each answered request | admission | atomic |
| in-flight set per worker (count per class) | placement, transport | placement, telemetry | one mutex per worker |
| liveness per worker | health checker | placement, failover | the same mutex |
| slowdown table (class × class → ratio) | loaded at start | contention scorer | read-only |

- This state is the only copy, not a copy of something stored elsewhere.
- **One mutex per worker guards its in-flight set and its liveness**, so they are always read and written
  together.
- **Reservation is atomic.** Placement scores two candidates, then checks under the winner's mutex that it
  is still live and below its cap, and takes the slot. If that fails, it picks a new pair once; if that
  fails too, the request goes to the head of the queue, since it was already admitted.
- Admission, placement and dispatch share one mutex in `internal/admission`, never held across a call to
  a worker.
- Every package that touches this state is tested with `go test -race`.

### Changes of the worker set

Discovery reports the whole set each time and the proxy applies the difference.

- **A new worker is pending.** It is probed at once and gets no request until a probe succeeds.
- **A removed worker drains.** It takes no new request, finishes the ones it has, then its connection
  closes. It leaves the health checker first, so nothing can eject it and cancel that work. Its slots stop
  counting against the limit at once.
- **A changed address** under the same ID is a removal and an addition.
- If every worker is replaced at once, no worker is live for a moment and the queue is dropped with
  `no_worker`.

---

## 4. Admission

### Limiter

`-limiter` chooses one of two. `static`, the default, is the sum of worker caps. `gradient` adapts to
latency; it did worse on the pool measured here (experiment 2b, §8).

The gradient limiter follows Netflix's concurrency-limits. It estimates the no-load latency of each class
and compares every answered request with it:

```
gradient  = 1                                      if rtt < tolerance × rtt_noload[class]
          = clamp(rtt_noload[class] / rtt, 0.5, 1) otherwise
estimate  = limit × gradient + min(queue_length, headroom_max)
limit     = clamp(limit + smoothing × (estimate − limit), worker_count, sum_of_caps)
effective = clamp(limit, live_worker_count, sum_of_live_worker_caps)   (at read time)
```

| Setting | Value |
|---|---|
| `tolerance` | 1.5 (`-limit-tolerance`) |
| `smoothing` | 0.2 |
| `headroom_max` | 1 |
| samples a class needs before its baseline counts | 20 |
| baseline window | 2 min (`-limit-window`) |

- **Slow requests lower the limit, waiting requests raise it.** It starts at the ceiling and only grows
  while something is queued.
- **The ceiling matters.** Without it, a full queue would raise the stored limit without bound, and it
  would take many slow requests to bring it back.
- **The bounds follow the worker set (§3), not liveness.** Admission clamps again to the live workers when
  it reads the limit. A new worker's slots count at once.
- **RTT is worker time plus network, without the proxy's own queue.** Including the queue would make the
  limiter react to a backlog the proxy created.
- **Only answered requests count**, so samples lean towards the faster ones.
- **The baseline is the 10th percentile** over the current window and the one before. The minimum would
  let one unusually fast sample make every later one look like overload.
- **Each class has its own baseline**, so a slow class is not read as overload. All classes move one limit.

**It must see the pool below capacity first.** Under constant full load every sample shares a worker, the
baseline drifts up to that latency and the limit rests at the ceiling. Netflix's limiter lowers the limit
now and then to probe; v1 does not. Experiment 2b runs 10 minutes at half capacity before the overload.

**What it can see here.** The proxy never sends a worker more than its cap, so RTT grows only through
contention inside a worker. With two workers at cap 2 the limit can only be 2, 3 or 4. The limiter should
matter more for workers whose capacity is not known, such as vLLM with `max_num_seqs`; that is not
measured.

**Expected and measured.** No gain was expected on this pool. Experiment 2b found a loss of about 6% of
goodput, consistent with mismatched thresholds: the limiter backs off at 1.5× the lone latency while
deadlines sit at 5×, so an empty slot costs more than sharing it does.

A simulation test checks that the limit settles instead of oscillating, once with a worker that thrashes
past its capacity and once with a hard cap.

### Queue

Bounded, in memory, FIFO. A request is dropped when a slot opens, or by a periodic sweep, if:

- it waited longer than `max_queue_wait`;
- its deadline expired, or its remaining budget is below the send floor;
- no worker is live, which drops the whole queue so that a dead pool fails fast.

An unbounded queue turns overload into a latency collapse, and a persisted one turns the proxy into a
message broker. The pass-through setup of experiment 2a (huge queue, no maximum wait, no deadline drop)
is only a baseline, not a supported mode.

### Why goodput

The primary metric is goodput: requests completed *within their deadline* per second, as the client sees
it. A response that arrives after the client gave up is wasted worker time. Raw request rate is not
reported.

---

## 5. Placement

### Power of two choices

Placement compares two random live workers and takes the lower score. Unlike scoring the whole pool, this
does not send a burst of requests to the same worker.

### Scorer interface

```go
type Scorer interface {
    // Score returns the expected cost of placing a request of class c on
    // worker w given w's current in-flight set. Lower is better.
    Score(w WorkerState, c Class) float64
}
```

| `-scorer` | Score |
|---|---|
| `leastinflight` (default) | `in_flight(w) + 1` |
| `contention`, needs `-slowdown` | `(in_flight(w) + 1) × (slowdown[r][c] + slowdown[c][r])` |

`r` is the class already running on `w`. On an empty worker the sum is 2, both ratios taken as 1.

- **The score counts both directions:** how much the running request slows the new one, and the reverse.
  With only the first, a heavy request could land next to a light one that then misses its deadline.
- **Only the pair total matters.** Placing a `prefill` compares `2 × slowdown[p][p]` with
  `slowdown[d][p] + slowdown[p][d]`. If all totals are equal, `contention` ranks workers like
  `leastinflight` and has nothing to add.
- **The latency of the class itself is left out**, since it is the same for both candidates.
- **`contention` needs a cap of exactly 2**, checked at startup, so at most one other request is running.
  A higher cap needs a rule for combining several classes and is left to v2.

Both scorers share the same limiter, queue and health logic, so experiment 3 changes one thing only.

### Slowdown table

`slowdown[a][b]` is how many times slower a request of class `b` gets when a request of class `a` runs on
the same worker. Only `wpcp calibrate` writes the table used on a real worker:

1. Run class A alone on one worker and record its latency.
2. Run class A while class B keeps the second slot busy for a set share of the time (`-busy`, 0.8), and
   record A's latency.
3. Write `slowdown[b][a] = latency(A with B) / latency(A alone)` for every ordered pair.

- **B follows the served load, not a loop without pauses.** In experiment 0b a `decode` next to such a
  `prefill` loop timed out, which gives a lower bound and no number. The table records the mix and load it
  was measured at.
- **Latency is wall clock at the client.** Ollama's own timings leave out the wait for the other slot: two
  `prefill` together reported about 4.2 s and took 8.3 s. They are kept for diagnosis only.
- **Every prompt starts with a random nonce**, as in experiment 0. Ollama reuses a repeated prefix, which
  would make `prefill` look almost free.
- **One worker is called directly**, with the other stopped and a short request before each case to show it
  is idle. If a timeout reaches a median or too few requests are valid, no table is written.
- **The proxy's cap must equal the worker's own parallelism** (`OLLAMA_NUM_PARALLEL`), and be 2.

### Table file

JSON with `classes`, `slowdown` (row `a`, column `b`), `source` (`calibrate` or `fakeworker`), the mix and
load, and optional `phases` for diagnosis. The contention scorer, fakeworker and `calibrate` share one
package for it, `internal/picker/slowdown`.

### Request classes for the flagship target

| Class | Shape |
|---|---|
| `prefill` | long prompt, short output |
| `decode` | short prompt, long output |

They were picked on the guess that pairs of them cost differently, and experiment 0b confirmed it. The
pattern is consistent with the worker processing prompts first, not with the classes using different
hardware; the mechanism is not established.

---

## 6. Health and failover

### Health check

Each worker is probed with the standard gRPC health protocol. Transport errors on real requests (refused,
reset, `UNAVAILABLE`) also count as failures. A request that runs past its deadline does **not**: under
overload that is normal, and counting it would eject every worker when capacity is needed most. A hung
worker is caught by the probes, and by `attempt_timeout` for the requests on it.

### Outlier ejection

- Probe failures and request failures are counted apart, and a success resets only its own count.
- `eject_after` failures of one kind in a row eject the worker for `eject_for`. The period doubles with
  each further ejection up to `eject_max`, and halves again for every `eject_max` the worker stays live.
- An ejected worker gets no new request, and the ones running on it are cancelled and handed to failover.
- Only a successful probe after the period brings it back.
- The last live worker can be ejected too: a fast `no_worker` beats waiting out `attempt_timeout`.

### Failover

A request is moved only if it is flagged safe, has not been moved before, has more budget left than the
send floor, and the retry budget has room.

The **retry budget** is `max(floor, fraction × in_flight)` requests in their second attempt at once. The
fraction keeps a dying pool from doubling its own load. The floor exists because on a small pool a
fraction alone rounds to zero. When the budget is spent, the request gets `failover_budget`.

The floor must be at least `eject_after + cap − 1`, checked at startup. One stopped worker fails up to
`eject_after − 1` requests before it is ejected and up to `cap` more as it is ejected, and all of them may
need a second attempt at once. On two workers this equals every slot, so the budget only limits failover
on a larger pool. The bound holds while `attempt_timeout` is longer than an ejection by probes, at most
`eject_after × interval + probe timeout` (1.7 s with the defaults).

A moved request waits at the head of the queue for a worker other than the one it failed on. If only that
worker has a free slot, the requests behind it go first. It counts against the budget until its second
attempt ends.

A request whose client gives up leaves the queue at once. Requests that reach a failing worker before it
is ejected fail there, about `eject_after` of them plus the ones already running.

Only these names are used for the mechanisms: *failover*, *retry budget*, *fault injection*, *ejection*.

---

## 7. Worker contract

### Protocol

```proto
service Worker {
  rpc Execute(ExecuteRequest) returns (ExecuteResponse);
}

message ExecuteRequest {
  string class       = 1;   // copied from X-Wpcp-Class
  int64  deadline_ms = 2;   // absolute, unix millis; final cutoff for the whole request
  bytes  payload     = 3;   // opaque to the proxy
}

message ExecuteResponse {
  int32  status     = 1;
  bytes  payload    = 2;
  map<string, int64> timings_ms = 3;   // server-side timings, read only by calibrate
}
```

Health uses `grpc.health.v1.Health`. The proxy never looks inside `payload` or `timings_ms`.

### fakeworker

A worker for development and fault injection, with a latency per class, a concurrency cap, an optional
slowdown table and `POST /die` to stop it.

- The slowdown applies while two requests overlap. Requests over the cap wait inside the worker, as in
  Ollama.
- On SIGTERM it finishes the requests in flight, then exits. On Kubernetes a 5 s `preStop` sleep lets the
  proxy drop the endpoint first, and the 45 s grace period is longer than any deadline used here.

### Ollama adapter

A thin process between the proxy and one Ollama. The payload is the client's Ollama request body; the
adapter sets `model`, `stream: false` and `num_thread`, and drops `keep_alive`.

- A failed connection to Ollama becomes `UNAVAILABLE`, so the proxy counts it as a worker failure (§6). An
  HTTP 5xx becomes `INTERNAL` and reaches the client as 502.
- It reports `SERVING` only while `GET /api/version` on Ollama answers in time, so a hung Ollama behind a
  live adapter is still ejected.

Setup rules that make the numbers meaningful:

- **Each Ollama has its own core set** (`--cpuset-cpus`), with one thread per vCPU, 6 here. Contention
  between workers is lower but not gone: about 30% on `prefill` (experiment 0a).
- **The proxy and adapters use a third core set.** k6 runs on the Windows host and is not pinned, which
  adds the same noise to both sides of a comparison.
- **`OLLAMA_NUM_PARALLEL` equals the proxy's cap**, 2.
- **The model is small** (about 1B parameters, 4-bit), so two of them fit in memory.
- **The prompt store of `llama-server` is off** (`LLAMA_ARG_CACHE_RAM=0`). With random prefixes it only
  grows until the worker swaps.

**WSL2 caveat.** Docker on Windows pins containers to vCPUs of a VM, and Hyper-V may run a vCPU on any
physical core. Core sets use whole sibling pairs, measurements are repeated and reported with their
spread, and numbers are indicative, not exact. Experiment 0 measures the isolation this gives.

**Faults.** A process stop is `docker stop -t 0` or `POST /die`. A network partition uses `tc netem` from
a helper container in the worker's network namespace. Scripts are in `experiments/faults/`.

### vLLM adapter

Not in v1.0. It would have the same shape as the Ollama adapter, over vLLM's OpenAI-compatible API.

---

## 8. Experiments

Each experiment is a k6 script and a `series.sh` under `experiments/k6/`, except experiment 0, which calls
Ollama directly from `experiments/probe/`. A run that misses its pass criterion is reported as failed, not
tuned until it passes.

| # | Verdict | Numbers |
|---|---|---|
| 0 | pass: core sets isolate workers, class pairs differ in cost | [probe](../experiments/probe/README.md) |
| 1 | pass for the three cases hit | [failover](../experiments/failover/README.md) |
| 2a | pass: admission control keeps goodput at capacity | [overload](../experiments/overload/README.md) |
| 2b | the gradient limiter loses to the static limit | [limit](../experiments/limit/README.md) |
| 3 | main run pass, secondary run fail as predicted | [placement](../experiments/placement/README.md) |

The plan, as fixed before measuring:

| # | Question | Setup | Metric | Pass |
|---|---|---|---|---|
| 0a | Does a core set actually isolate workers on this hardware? | A alone on core set 1; A on set 1 with B looping on set 2; A and B on set 1 | latency of A in each case, repeated runs | for both classes, the lowest same-set slowdown is at least 1.2, above the highest cross-set slowdown, and at least twice its excess over 1 (Experiment 0 protocol below); if not, core sets do not separate workers on this machine and the candidate is switched |
| 0b | Does the cost of sharing a worker differ between class pairs? | call Ollama directly, random prompt prefix (§5): `prefill` alone and `decode` alone, then each with a loop of `prefill` in the second slot, then each with a loop of `decode` | the four table entries on wall-clock latency (§5), the three pair totals `p+p`, `p+d`, `d+d`, and their run-to-run spread; per-phase ratios for diagnosis | the range of `p+d` over rounds does not overlap the range of `p+p` or of `d+d`, and the report names which (§5: the cross total against a same-class total is the signal); if it overlaps both, experiment 3 cannot win and the pitch changes now, before any placement work |
| 1 | What happens when a worker dies mid-load? | steady load; at T stop one worker (run once with process stop of the Ollama container, not the adapter; once with network partition) | success rate over the run, time until goodput recovers, from k6 time series | success rate of `safe_to_failover` requests stays near 100%; recovery bounded by health interval plus ejection threshold |
| 2a | Does admission control protect goodput under overload? | single class, offered load at 3× capacity; bounded queue with deadline drop vs pass-through (experiment-only configuration: very large queue capacity, `max_queue_wait` and deadline drop disabled, cap still enforced) | goodput, client timeouts, p99 of admitted requests | with admission, goodput does not collapse and admitted p99 stays under the class deadline; without it, timeouts dominate |
| 2b | Does the gradient limiter add anything over a fixed limit on this pool? | mixed classes with the most expensive pair from calibrate, queue fixed; gradient limiter vs static limit = sum of caps | goodput, p99 per class | gradient beats static by a margin outside noise, or the result is "no gain on a pool with a known hard cap", which §4 predicted before measuring and which is reported as such |
| 3 | Does the contention scorer beat least-in-flight? | `prefill` and `decode` in equal shares at 80% of pool capacity, limiter fixed, scorer is the only variable | p99 per class, goodput | contention scorer improves p99 or goodput by a margin outside run-to-run noise; otherwise the result is "no measurable gain", and the pitch changes accordingly |

### Experiment 0 protocol

Fixed before measuring. The thresholds are chosen, not derived from data.

- **Requests.** `prefill`: about 900 prompt tokens, `num_predict` 1. `decode`: about 20 prompt
  tokens, `num_predict` 200. A random prefix starts every prompt. Latency is wall-clock at the
  runner (§5); Ollama's two phase timings are recorded per request for diagnosis only.
- **Validity.** A request is invalid when a `decode` returns fewer than 200 tokens or a prompt
  length is off its class. A `prefill` whose prompt time is under 10% of the round's alone median
  is flagged as prompt reuse. Timeout 60 s per request, about 6 times the slowest uncontended
  request. A case with under 80% valid requests is not measurable and is reported as such.
- **Bounded cases.** In the 0a same-set case and in the four 0b cases with a background loop, a
  timeout is extreme contention, not a broken request: it counts as a latency of 60 s, and a median
  that a timeout reaches is only a lower bound. Once a class has more than half its requests of a
  round timed out in such a case, its median is settled and the remaining requests of the round
  are skipped.
- **Lower bounds in verdicts.** A lower bound is never read as an exact value. A range holding
  lower bounds is apart from another only when its lowest value is above the other's highest; if
  it is not, or both hold lower bounds, the comparison is inconclusive, never a pass or a fail.
  In 0a, a class whose same-set lower bounds meet every condition passes; if they miss one, the
  class is inconclusive.
- **Cases.** Before each case the workers must be idle: CPU under 5% and a one-token request
  answered in under 2 s by A, and in 0a by B as well, which also brings B's memory back before it
  runs next to A. The check repeats for up to a minute; otherwise the run stops. Each case then
  sends 3 unmeasured requests to A, before any background loop starts, to bring the model back into
  RAM. A background loop keeps exactly one request in flight, starts 2 s before the first measured
  request and stops after the last one, so Ollama never queues beyond its two slots (§5). Case
  order rotates every round.
- **Ratios.** Every slowdown divides a case median by the alone median of the same round, so drift
  between rounds stays out. Spread is the min–max over rounds.
- **Recorded, not used to drop a case.** Windows page-ins and VM swap-ins per case, reported next
  to the numbers without a threshold; both cpusets as Docker reports them.
- **0a.** A sends one request at a time, alternating classes, 10 of each per case; B runs one
  `prefill` loop and one `decode` loop; 3 rounds.
- **0b.** A only, B stopped; 20 measured requests per case; 5 rounds.
- **Thread count.** Settled in the dry run before 0a, A alone, 10 requests per class: the physical
  core count (3) would be used if at most 15% slower than the vCPU count (6). Measured twice, the
  second time in alternating blocks after the prompt store was turned off: 3 threads were 64%
  slower on `prefill` and 27% on `decode` (52% and 19% the first time), so workers run 6 threads.

### Experiment 0 results

Run on 2026-12-11.

- **0a passes.** On the same core set another worker slows `prefill` 2.09–2.32×, on a different one
  1.30–1.32×. `decode` timed out on the same set, likely from 12 threads on 6 vCPUs. Experiments 1 and 3
  carry the remaining 30% as background.
- **0b passes.** The mixed pair costs at least 8.34, against 3.94–4.09 for two `prefill` and 2.33–2.39 for
  two `decode`. A `decode` next to a `prefill` loop barely runs, while the `prefill` is not slowed,
  consistent with llama-server processing prompts first. That cell, `slowdown[prefill][decode]`, is only a
  lower bound here; `calibrate` measures it at the served load (§5).

### Experiment 1 needs time series

Recovery time is how long goodput takes to return to its level before the fault. An end-of-test summary
cannot show that, so `experiments/k6/recovery` computes it from the CSV k6 writes.

### Experiment 1 results

Run on 2026-12-14.

- **Ollama passes for the three cases hit.** Over 10 process stops and 10 network cuts, all 26 safe
  requests in flight returned 200 within their deadline. A `decode` that has run longer, then moves next
  to a `prefill`, is not covered.
- **fakeworker passes.** 6 of 6 runs, goodput back within 2.0 s.

### Experiment 2a results

Run on 2026-12-14.

- **Passes on both pools.** At 3× capacity, goodput with admission control is 1.01X on fakeworker (3 of 3
  runs) and 1.04X on Ollama (1 run). Without it, 0.008X and 0.05X, with 99.7% and 98.4% of requests timing
  out at the client.
- **It protects goodput, not latency.** Admitted requests finish close to their deadline (median 1.9 s of
  2 s, 19.8 s of 21 s), because the maximum queue wait uses up almost all the slack.

### Experiment 2b results

Run on 2026-12-15.

- **The gradient limiter loses.** Ollama at 2× capacity, 3 runs each: static 0.302–0.304/s (0.94X),
  gradient 0.282–0.287/s (0.88X), no overlap.
- **It trades `prefill` for `decode`.** Over three runs, 14 `decode` deadline misses against 40, but 123
  fewer `prefill` answered. §4 has the likely reason.

### Experiment 3 has two runs

**Main run: real worker, calibrated table.** Tests whether the signal exists in a real worker. Only these
numbers go into the main README.

**Secondary run: fakeworker, perturbed table.** fakeworker slows requests by a table T, and the scorer
gets T with random noise strong enough to change the ranking of some pairs. Tests whether the scorer holds
up when the table is imprecise. Pass: it still beats least-in-flight outside run-to-run noise, and is
within noise of the run with the exact table. Losing to least-in-flight is a failed run.

A run where the scorer reads the same table the worker uses to slow itself is circular, and is never the
main result.

### Experiment 3 results

Run on 2026-12-13.

- **The main run passes.** At 80% of capacity, 3 runs per scorer: goodput 0.280–0.281/s with `contention`,
  0.272–0.273/s with `leastinflight`, no overlap. `decode` deadline misses fell from about 6% to 0 and
  `decode` p99 from at least 38.9 s to 10.6 s. `prefill` did not get worse.
- **The gain is in the `decode` tail.** Goodput is capped by the sent rate, so it could rise by about 3% at
  most. Capacity under `contention` was not measured.
- **The placement matches the table.** `contention` never put a `prefill` and a `decode` on one worker;
  `leastinflight` did in 38–41% of the state samples.
- **The secondary run fails, as predicted before measuring.** `decode` p99 is 1684–1688 ms with the
  perturbed table, 1660–1679 ms with `leastinflight` and 955 ms with the exact table. The perturbation
  flips the one choice this load tests.

### Go or no-go after experiment 3

**Go.** The cost of a class pair is a signal `leastinflight` does not have, and it helped on a real worker.
That holds for what was measured: two classes in an even, alternating load, two workers at cap 2, and a
table that ranks the deciding pair correctly. Other models, bursty load, larger pools and stale tables are
not covered.

---

## 9. Package layout

```
worker-pool-control-plane/
├── cmd/
│   ├── wpcp/            # main: flags, wiring, worker set, `calibrate` subcommand
│   ├── fakeworker/      # development worker with slowdown model
│   └── ollama-adapter/  # gRPC Worker in front of one Ollama
├── internal/
│   ├── limiter/         # static and gradient limiters         core
│   ├── queue/           # bounded queue, drop rules            core
│   ├── picker/          # P2C, scorers, slowdown table file    core
│   ├── pool/            # worker set, per-worker state         core
│   ├── admission/       # admit, queue or reject; worker slots
│   ├── ingress/         # HTTP server, headers, deadlines, failover
│   ├── transport/       # gRPC client to workers
│   ├── adapter/
│   │   └── ollama/      # gRPC Worker -> Ollama HTTP
│   ├── health/          # health polling, ejection, retry budget
│   ├── discovery/       # static list, Kubernetes EndpointSlices
│   ├── calibrate/       # measures the slowdown table on one worker
│   └── telemetry/       # Prometheus metrics, OTel setup
├── api/proto/           # worker.proto and generated code
├── deploy/
│   ├── compose/         # fakeworker and Ollama pools, tables, observability profile
│   └── k8s/             # kind manifests
├── experiments/
│   ├── probe/           # experiment 0: setup, runner, report, results
│   ├── failover/        # experiment 1 report
│   ├── overload/        # experiment 2a report
│   ├── limit/           # experiment 2b report
│   ├── placement/       # experiment 3 report
│   ├── k6/              # load scripts, series, report tools, raw results
│   ├── perturb/         # writes the perturbed table of experiment 3
│   └── faults/          # process stop and network fault scripts
├── docs/
│   ├── design.md
│   ├── roadmap.md
│   └── img/
├── .github/workflows/   # vet, test with race detector
├── CHANGELOG.md
├── Makefile
├── go.mod
└── README.md
```

- *core* packages import only the standard library and each other, and know nothing of HTTP, gRPC,
  Prometheus or OpenTelemetry.
- `telemetry` only reads core objects. The request spans are made in `ingress`.
- Everything is under `internal/`: this is a service, not a library.
