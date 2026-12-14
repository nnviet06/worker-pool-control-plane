# Builds wpcp, fakeworker and ollama-adapter as static binaries; pick one with --target.
# The netem target is the helper that experiments/faults/cut-network.sh runs next to a worker.
FROM golang:1.27.3 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY api ./api
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -o /out/ ./cmd/wpcp ./cmd/fakeworker ./cmd/ollama-adapter

FROM gcr.io/distroless/static-debian12:nonroot AS wpcp
COPY --from=build /out/wpcp /wpcp
ENTRYPOINT ["/wpcp"]

FROM gcr.io/distroless/static-debian12:nonroot AS fakeworker
COPY --from=build /out/fakeworker /fakeworker
ENTRYPOINT ["/fakeworker"]

FROM gcr.io/distroless/static-debian12:nonroot AS ollama-adapter
COPY --from=build /out/ollama-adapter /ollama-adapter
ENTRYPOINT ["/ollama-adapter"]

FROM alpine:3.25.0@sha256:69447917796609cfd4bc55d0e4989e311549510ca3c5ee4eb768e25dce5f78bc AS netem
RUN apk add iproute2-tc
