# Changelog

Notable changes by version, newest first. Housekeeping commits (docs edits,
templates) are left out.

## v1 (in progress)

### Planned

- Ollama adapter and fault injection, then experiment 1: a worker dies under load (#15, #18, #19).
- Class-aware placement and `wpcp calibrate`, then experiment 3 against least-in-flight.
- Gradient limiter (#8) and per-class timeouts (#9).

### 12/2026 — Set up Ollama (#10)

- Two Ollama workers on separate core sets, with a runner and report on wall-clock latency.
- Core sets keep workers mostly apart: sharing one slows `prefill` 2.1–2.3×, a separate one about 1.3×.
- A `prefill` next to a `decode` costs at least twice a same-class pair, so placement should keep classes apart.

### 11/2026 — Compute recovery time from k6 time series (#14)

- A tool that reads a load test over time and reports how long the pool takes to serve normally again after a worker stops.

### 11/2026 — Stop a failover request from blocking the queue head (#7)

- A request moving to another worker no longer blocks the requests behind it while it waits for a free slot.
- A request whose client has given up leaves the queue at once.

### 11/2026 — Eject a worker on separate probe and request failures (#6)

- Health checks and real requests keep separate failure counts, so a passing health check no longer hides failing requests.
- An ejected worker returns only after a health check succeeds, and is kept out longer if it keeps failing.
- Invalid health settings stop the proxy at startup.

### 10/2026 — Prototype

- Admission control with a bounded queue, P2C placement, gRPC transport, health checks, ejection, failover under a retry budget, fakeworker and k6 scripts.

### 10/2026 — Project setup

- Go module, Makefile with race-detector tests, CI.

### 09/2026 — Design

- Design document and roadmap.
