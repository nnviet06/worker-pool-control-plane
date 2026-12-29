<div align="center">

# worker-pool-control-plane

### A load balancer for slow, expensive workers.

[![CI](https://github.com/nnviet06/worker-pool-control-plane/actions/workflows/ci.yml/badge.svg)](https://github.com/nnviet06/worker-pool-control-plane/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/Go-1.27-00ADD8?logo=go&logoColor=white)
![gRPC](https://img.shields.io/badge/gRPC-244c5a?logo=grpc&logoColor=white)
![k6](https://img.shields.io/badge/k6-7D64FF?logo=k6&logoColor=white)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[Overview](#overview) · [Results](#results) · [Quick start](#quick-start) · [Features](#features) · [How it works](#how-it-works) · [Limits](#limits) · [Docs](#docs)

</div>

## Overview

Workers are limited, requests are not. When workers are slow and expensive, something has to decide
which request runs, which waits, and which is turned away.

Say twenty AI agents share one self-hosted model server that answers two at a time. Everyone waits, many
give up, and if the server dies, its unfinished answers are lost.

`wpcp` sends each request to a free worker, queues a few, and rejects the rest at once with a reason. If
a worker dies, its requests can move to another. This repo tests that on two self-hosted Ollama workers,
by overloading them and taking one down.

| Problem | What happens |
|---|---|
| **Overload** | every request waits, then times out |
| **Worker death** | its running requests are lost |
| **Dead worker that looks idle** | it fails fast, so it attracts more requests |
| **Hung worker** | it accepts requests and never answers |
| **Failover overload** | moved requests pile onto the workers left |
| **Contention** | some pairs of requests slow each other far more than others |

## Results

Measured with k6 on one laptop, on two Ollama workers running Llama 3.2 1B, 2 requests each. The pass
criteria were fixed before measuring. The load has two classes of request: `prefill`, a long prompt
with a short answer, and `decode`, a short prompt with a long answer.

| Question | Without | With | Verdict |
|---|---|---|---|
| Does admission control protect goodput at 3× capacity? | 5% of capacity, 98% of requests time out | 104% of capacity, the rest get a 503 | [pass](experiments/overload/README.md) |
| Does placement by class contention beat least-in-flight at 80% of capacity? | about 6% of `decode` requests miss their deadline, p99 ≥ 38.9 s | none miss it, p99 10.6 s | [pass](experiments/placement/README.md) |
| Do requests survive the death of their worker? | – | 26 of 26 in flight returned 200 in their deadline, over 20 faults | [pass for the three cases hit](experiments/failover/README.md) |
| Does an adaptive limit beat a fixed one at 2× capacity? | fixed: 94% of capacity | adaptive: 88% of capacity | [no, it loses](experiments/limit/README.md) |

Goodput is requests answered within their deadline per second. Capacity is the goodput of a full
pool, measured before each experiment. The [limits](#limits) say what the numbers do not cover.

## Quick start

Needs Go 1.27, no model and no Docker. Two fake workers take 2 seconds per request. The script sends four
requests at once, two per worker, and stops worker a while they run. The header
`X-Wpcp-Safe-To-Failover` tells the proxy that a request may be started a second time.

<details>
<summary><b>Linux and macOS</b></summary>

Start two fake workers and the proxy, each in its own terminal:

```bash
go run ./cmd/fakeworker -grpc 127.0.0.1:50051 -admin 127.0.0.1:8081 -latency default=2s
go run ./cmd/fakeworker -grpc 127.0.0.1:50052 -admin 127.0.0.1:8082 -latency default=2s
go run ./cmd/wpcp -workers "a=127.0.0.1:50051,b=127.0.0.1:50052"
```

Send the requests and stop a worker:

```bash
# 1. send four requests at once
curl -s -Z --parallel-immediate -H 'X-Wpcp-Safe-To-Failover: true' -d hello \
  -o /dev/null -w '%{http_code} after %{time_total}s\n' 'http://127.0.0.1:8080/?n=[1-4]' &

# 2. stop worker a while they run
sleep 1
curl -s -X POST http://127.0.0.1:8081/die

# 3. wait for the answers
wait
```

Or run the pool in Docker, with Prometheus, Grafana (http://127.0.0.1:3000) and Tempo:

```bash
export OTLP_ENDPOINT=tempo:4317   # send traces to Tempo
docker compose -f deploy/compose/compose.yaml --profile observability up -d --build
```

Or on a local Kubernetes cluster, with kind, kubectl and make:

```bash
make kind-up
kubectl -n wpcp port-forward svc/wpcp 8080 9090
```

</details>

<details>
<summary><b>Windows (PowerShell)</b></summary>

Start two fake workers and the proxy, each in its own terminal:

```powershell
go run ./cmd/fakeworker -grpc 127.0.0.1:50051 -admin 127.0.0.1:8081 -latency default=2s
go run ./cmd/fakeworker -grpc 127.0.0.1:50052 -admin 127.0.0.1:8082 -latency default=2s
go run ./cmd/wpcp -workers "a=127.0.0.1:50051,b=127.0.0.1:50052"
```

Send the requests and stop a worker:

```powershell
# 1. send four requests at once
$requests = Start-Process curl.exe -NoNewWindow -PassThru -ArgumentList `
  '-s -Z --parallel-immediate -H "X-Wpcp-Safe-To-Failover: true" -d hello -o NUL -w "%{http_code} after %{time_total}s\n" "http://127.0.0.1:8080/?n=[1-4]"'

# 2. stop worker a while they run
Start-Sleep 1
curl.exe -s -X POST http://127.0.0.1:8081/die

# 3. wait for the answers
$requests.WaitForExit()
```

Or run the pool in Docker, with Prometheus, Grafana (http://127.0.0.1:3000) and Tempo:

```powershell
$env:OTLP_ENDPOINT = "tempo:4317"   # send traces to Tempo
docker compose -f deploy/compose/compose.yaml --profile observability up -d --build
```

Or on a local Kubernetes cluster, with kind, kubectl and make:

```powershell
make kind-up
kubectl -n wpcp port-forward svc/wpcp 8080 9090
```

</details>

All four requests return **200**: two after about 2 seconds, and the two that were on worker a after about 4,
once they have run again on b. Without the header those two return `502`. To try it again, start
worker a again and wait a few seconds.

The Ollama pool (`deploy/compose/ollama.yaml`) needs the model set up as in
[experiments/probe](experiments/probe/README.md). Load scripts for [k6](https://k6.io) are in
`experiments/k6`.

<details>
<summary><b>Request headers and errors</b></summary>

| Header | Meaning | Default |
|---|---|---|
| `X-Wpcp-Class` | request class | `default` |
| `X-Wpcp-Deadline-Ms` | budget for the whole request | `-class-deadline`, else `-deadline` (5s) |
| `X-Wpcp-Attempt-Timeout-Ms` | budget for one attempt, below the deadline | `-class-attempt-timeout`, else `-attempt-timeout` (3s) |
| `X-Wpcp-Safe-To-Failover` | `true` if the request may start twice | `false` |

| Status | Meaning |
|---|---|
| `400`, `413` | invalid header, or body too large |
| `502` | the worker failed and the request was not moved |
| `503` | not served; `X-Wpcp-Reason` is `queue_full`, `queue_wait`, `deadline`, `no_worker` or `failover_budget` |
| `504` | the request ran out of time on the worker |

The admin port (`:9090`) serves `/metrics` and `/debug/state`.

</details>

## Features

- **Admission control.** Requests run up to the pool's capacity, wait in a bounded in-memory queue, or are rejected at once when it is full.
- **Deadlines.** Each request carries an absolute deadline to the worker, and each attempt has its own timeout, with defaults per class. Requests that can no longer finish in time are dropped from the queue.
- **Placement.** Compares two random workers and takes the better one, by requests in flight or by how much the new request and the running one would slow each other. `wpcp calibrate` measures that slowdown on a real worker.
- **Health and ejection.** gRPC health probes plus transport errors on real requests. A failing worker is ejected for a period that grows with repeated failures.
- **Failover with a retry budget.** A request the client marks safe moves at most once, to a different worker. A budget caps second attempts so a dying pool does not double its own load.
- **Worker discovery.** A fixed list, or the EndpointSlices of a Kubernetes Service. New workers wait for a good probe, removed ones finish their requests.
- **Metrics and traces.** Prometheus metrics, a Grafana dashboard, and OpenTelemetry traces that show the candidates and scores of every placement.
- **Small worker contract.** One gRPC method. An Ollama adapter and a fake worker for local runs and fault injection are included.

## How it works

```mermaid
flowchart LR
    client([client]) -- HTTP --> ingress
    ingress --> admission["admission<br/>limiter, queue"]
    admission --> picker["picker<br/>P2C over pool"]
    picker --> transport
    transport -- gRPC --> worker([worker])
    transport -. "worker fails: failover once,<br/>to another worker" .-> admission
    health["health<br/>probes + transport errors"] -. ejection .-> picker
    discovery["discovery<br/>static list or Kubernetes"] -. worker set .-> picker
```

Every request passes four decisions: admit, wait, pick a worker, send. All
four read in-memory control-plane state: the admission limit, the requests in
flight per worker, and which workers are live.

<details>
<summary><b>Repository map</b></summary>

```
cmd/wpcp            proxy: flags, wiring, worker set, calibrate
cmd/fakeworker      gRPC worker with latency per class, a slowdown table and POST /die
cmd/ollama-adapter  gRPC worker in front of one Ollama
internal/admission  admit, queue or reject; hand out worker slots
internal/pool       worker set, per-worker slots and liveness
internal/picker     power of two choices, scorers, slowdown table
internal/queue      bounded queue and drop rules
internal/limiter    admission limit: static or gradient
internal/health     probes, ejection, retry budget
internal/ingress    HTTP side, headers, failover
internal/transport  gRPC client to workers
internal/discovery  static list, Kubernetes EndpointSlices
internal/telemetry  Prometheus metrics, OpenTelemetry setup
internal/calibrate  measures the slowdown table
api/proto           worker contract
deploy              Compose pools, observability profile, kind manifests
experiments         load scripts, fault scripts, reports and raw results
```

</details>

### Metrics and traces

**Grafana + Prometheus**

![Grafana dashboard of four fake workers under mixed load with three faults](docs/img/grafana-fakeworker-10m.png)

*Ten minutes on four fake workers: mixed classes, the adaptive limiter, two overloads and three worker
faults (red). For watching the proxy, not a source of published numbers.*

**Grafana + OpenTelemetry**

![Trace of a request that failed over](docs/img/tempo-fakeworker-failover.png)

*One request that failed over. It goes to a, the cheaper of the two workers (score 2 against 7.2), a is
stopped, and the second attempt runs on b. The score table is a one-off dashboard, not in the repo.*

## Limits

- **One proxy process.** It is a single point of failure, with no state shared between replicas.
- **One laptop, two workers, one 1B model.** The numbers are indicative. They say nothing about GPUs, larger pools or other models.
- **Failover on Ollama is tested in three cases.** A `decode` that has run for 15 s or more when its worker dies is not covered ([#34](https://github.com/nnviet06/worker-pool-control-plane/issues/34)).
- **Placement by contention needs a correct table.** With a table wrong on the deciding pair, it did slightly worse than least-in-flight. It works with 2 requests per worker, no other cap.
- **The adaptive limiter is off by default,** because it lost to the fixed limit here. It is meant for workers whose capacity is not known, which is not measured.
- **Kubernetes is for discovery only.** It runs on kind with fake workers, and no number comes from it.

## Docs

- [design.md](docs/design.md): how it is built and why
- [Experiment reports](docs/design.md#8-experiments): every number, with method and raw data
- [roadmap.md](docs/roadmap.md) and [CHANGELOG.md](CHANGELOG.md): what is done and what is left

## License

[MIT](LICENSE)
