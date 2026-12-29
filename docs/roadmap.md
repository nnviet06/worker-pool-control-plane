# worker-pool-control-plane — roadmap

What is done and what is left. The reasons are in [design.md](design.md).

## Order of work

The proxy is built from the inside out:

```mermaid
flowchart LR
    A[Control logic] --> B[Data path] --> C[Worker adapter] --> D[Resilience] --> E[Telemetry] --> F[Discovery]
```

| Layer | Packages |
|---|---|
| Control logic | `limiter`, `queue`, `picker`, `pool` |
| Data path | `ingress`, `admission`, `transport`, `cmd/wpcp` |
| Worker adapter | `api/proto`, `cmd/fakeworker`, `adapter/ollama`, `calibrate` |
| Resilience | `health`, `experiments/faults` |
| Telemetry | `telemetry`, Prometheus, Tempo, Grafana |
| Discovery | `discovery` (static, Kubernetes) |

## Phases

Each phase answers one question. The real worker came before resilience on purpose: had experiment 3
shown no gain, the pitch would have changed early, when that was cheap.

### Phase 0 — Is there a signal to chase?
- [x] Go module, Makefile, CI with the race detector
- [x] Docker, k6 and `tc netem` checked on the laptop, core sets mapped (#10)
- [x] Experiment 0a, core sets: pass (#10)
- [x] Experiment 0b, cost of class pairs: pass (#10)

### Phase 1 — Is the state correct under concurrency?
- [x] Queue, picker and pool
- [x] Limiter: static, then gradient (#8)

### Phase 2 — Does a request go end to end?
- [x] Proto, fakeworker, HTTP side, gRPC client, `/debug/state`
- [x] First k6 script
- [x] Compose pool (#15)
- [x] Timeouts per class (#9)

### Phase 3 — Does the scorer work?
- [x] Contention scorer and fakeworker slowdown (#21)
- [x] Experiment 3, secondary run: fail, as predicted (#24)

### Phase 4 — Is the signal real on a real worker?
- [x] Ollama adapter (#19)
- [x] `wpcp calibrate` (#22)
- [x] Experiment 3, main run: pass (#24)
- [x] Go or no-go: go

### Phase 5 — What happens under faults and overload?
- [x] Health checks, ejection, failover, retry budget (#6, #7, #26)
- [x] Fault scripts: process stop (#15), network partition (#18)
- [x] Experiment 1, worker death: pass for the cases hit (#23)
- [x] Experiment 2a, admission control: pass (#35)
- [x] Experiment 2b, gradient limiter: loses to the static limit (#38)
- [ ] Late faults in experiment 1 (#34), after v1.0.0

### Phase 6 — Can we see inside?
- [x] Prometheus metrics and Grafana dashboard (#41)
- [x] OpenTelemetry traces and Tempo (#42)

### Phase 7 — Does discovery work on Kubernetes?
- [x] Workers added and removed at runtime (#43)
- [x] EndpointSlice discovery and kind manifests (#44)

### Phase 8 — Is it ready to show?
- [x] Results table in the README
- [ ] vLLM adapter (optional), after v1.0.0

## Branch conventions

- One branch per issue, `<type>/<issue>-<slug>`: `fix/`, `feat/`, `exp/` or `chore/`. It is deleted after
  merge and never reused.
- An `exp/` branch adds the k6 script, its `series.sh`, the raw results, a README with the numbers, and the
  verdict in design §8.
- Every PR passes `make test`, which runs with the race detector.
- `CHANGELOG.md` gets one entry per finished issue, not one per PR.
