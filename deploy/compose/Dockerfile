# Builds wpcp, fakeworker and ollama-adapter as static binaries; pick one with --target.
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
