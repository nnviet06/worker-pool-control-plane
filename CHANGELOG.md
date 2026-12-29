# Changelog

Notable changes by version, newest first. Each entry links to the issue that
explains the problem behind it. Housekeeping commits (docs edits, templates) are
left out.

## v1.0.0 — 12/2026

First release.

### 12/2026 — Worker discovery from Kubernetes EndpointSlices ([#44])

- Added worker discovery from a Kubernetes Service by watching its EndpointSlices, so
  the pool follows pods as they come and go.
- Added a kind setup with two fakeworkers, which now finish their requests before they
  stop.

### 12/2026 — Request tracing with OpenTelemetry ([#42])

- Added one trace per request, showing its wait in the queue, the workers compared
  with their scores, and each attempt.
- Added Tempo to the Compose observability profile.

### 12/2026 — Proxy metrics in Prometheus and Grafana ([#41])

- Added Prometheus metrics on the admin port, and a Compose profile with Prometheus
  and a Grafana dashboard.

### 12/2026 — Adding and removing workers at runtime ([#43])

- Implemented worker changes without a restart by sending no requests to a new worker
  until it passes a health check, and letting a removed one finish its requests.

### 12/2026 — Per-class timeouts ([#9])

- Added a default deadline and attempt timeout per request class, checked at startup.

### 12/2026 — Adaptive admission limit under contention ([#38])

- Compared the gradient limiter with the fixed limit on Ollama at twice the capacity.
  It reached 88% of capacity against 94%, so the fixed limit stays the default, see
  the [report](experiments/limit/README.md).

### 12/2026 — Admission limit adapted to latency ([#8])

- Implemented a gradient limiter that lowers the admission limit under contention by
  comparing the latency of each request with the usual latency of its class.

### 12/2026 — Admission control under overload ([#35])

- Measured goodput at three times the capacity. On Ollama it stayed at 104% of
  capacity with admission control and fell to 5% without it, see the
  [report](experiments/overload/README.md).

### 12/2026 — Ejection and failover around a dead worker ([#23])

- Tested failover on Ollama with 20 process stops and network cuts. All 26 requests in
  flight on the lost worker were answered within their deadline, see the
  [report](experiments/failover/README.md).
- Covered only three points in the life of a request, later ones are left to [#34].

### 12/2026 — Network partitions in a Compose pool ([#18])

- Added a script that cuts one worker off the network at a chosen time by dropping
  every packet it sends.

### 12/2026 — Failover budget rejections before ejection ([#26])

- Fixed safe requests being rejected when a worker stops by raising the failover
  budget to cover every request that worker can fail.

### 12/2026 — Contention placement compared with least-in-flight ([#24])

- Compared the two scorers on Ollama at 80% of capacity. With contention placement,
  `decode` requests missing their deadline fell from about 6% to 0 and their p99 from
  at least 38.9 s to 10.6 s, see the [report](experiments/placement/README.md).
- Found that contention placement does slightly worse than least-in-flight when its
  table is wrong about the pair that matters, tested on fakeworker.

### 12/2026 — Class-pair slowdown calibration on Ollama ([#22])

- Added `wpcp calibrate`, which builds the slowdown table by timing each class alone
  and next to every class on a real worker.

### 12/2026 — Proxy connection to Ollama workers ([#19])

- Added an adapter that puts Ollama behind the proxy, and a Compose pool with two
  Ollama workers.

### 12/2026 — Placement by class contention ([#21])

- Implemented a scorer that keeps costly class pairs apart by reading from a slowdown
  table how much two requests slow each other.
- Added the same slowdown to fakeworker, so the scorer can be tested without Ollama.

### 12/2026 — Process stops in a Compose pool ([#15])

- Added a Compose pool with the proxy and two fakeworkers, and a script that stops one
  worker at a chosen time.

### 12/2026 — Contention cost per class pair ([#10])

- Set up two Ollama workers on separate core sets and measured how much requests on
  one worker slow each other, see the [report](experiments/probe/README.md).
- Found that a `prefill` next to a `decode` costs at least twice as much as two
  requests of the same class.

### 11/2026 — Recovery time from k6 time series ([#14])

- Added a tool that computes how long goodput takes to recover after a worker stops.

### 11/2026 — Failover request blocking the queue head ([#7])

- Fixed a failover request blocking the queue while it waits for another worker by
  letting the requests behind it go first.
- Fixed requests staying in the queue after their client gave up.

### 11/2026 — Worker ejection on separate probe and request failures ([#6])

- Fixed passing health checks hiding failing requests by counting the two kinds of
  failure separately.
- Changed re-admission so that an ejected worker returns only after passing a health
  check, and stays out longer if it keeps failing.

### 10/2026 — Prototype

- Implemented admission control with a bounded queue, power-of-two-choices placement,
  and failover under a retry budget.
- Implemented health checks that eject failing workers.
- Added fakeworker, a gRPC worker for local runs, and the first k6 scripts.

### 10/2026 — Project setup

- Set up the Go module, a Makefile with race-detector tests, and CI.

### 09/2026 — Design

- Wrote the design document and roadmap.

[#44]: https://github.com/nnviet06/worker-pool-control-plane/issues/44
[#43]: https://github.com/nnviet06/worker-pool-control-plane/issues/43
[#42]: https://github.com/nnviet06/worker-pool-control-plane/issues/42
[#41]: https://github.com/nnviet06/worker-pool-control-plane/issues/41
[#38]: https://github.com/nnviet06/worker-pool-control-plane/issues/38
[#35]: https://github.com/nnviet06/worker-pool-control-plane/issues/35
[#34]: https://github.com/nnviet06/worker-pool-control-plane/issues/34
[#26]: https://github.com/nnviet06/worker-pool-control-plane/issues/26
[#24]: https://github.com/nnviet06/worker-pool-control-plane/issues/24
[#23]: https://github.com/nnviet06/worker-pool-control-plane/issues/23
[#22]: https://github.com/nnviet06/worker-pool-control-plane/issues/22
[#21]: https://github.com/nnviet06/worker-pool-control-plane/issues/21
[#19]: https://github.com/nnviet06/worker-pool-control-plane/issues/19
[#18]: https://github.com/nnviet06/worker-pool-control-plane/issues/18
[#15]: https://github.com/nnviet06/worker-pool-control-plane/issues/15
[#14]: https://github.com/nnviet06/worker-pool-control-plane/issues/14
[#10]: https://github.com/nnviet06/worker-pool-control-plane/issues/10
[#9]: https://github.com/nnviet06/worker-pool-control-plane/issues/9
[#8]: https://github.com/nnviet06/worker-pool-control-plane/issues/8
[#7]: https://github.com/nnviet06/worker-pool-control-plane/issues/7
[#6]: https://github.com/nnviet06/worker-pool-control-plane/issues/6
