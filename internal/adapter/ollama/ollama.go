// Package ollama lets the proxy use one Ollama endpoint as a worker: gRPC in, Ollama HTTP out.
package ollama

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	workerpb "github.com/nnviet06/worker-pool-control-plane/api/proto"
)

const maxResponseBytes = 16 << 20

// Config names the Ollama endpoint and the settings every request runs with.
type Config struct {
	URL       string // e.g. http://ollama-a:11434
	Model     string
	NumThread int
}

// Worker forwards Execute to Ollama's generate endpoint.
type Worker struct {
	workerpb.UnimplementedWorkerServer
	cfg    Config
	client *http.Client
}

// NewWorker returns a worker for cfg; requests end with the caller's context.
func NewWorker(cfg Config) *Worker {
	return &Worker{cfg: cfg, client: &http.Client{}}
}

// Execute sends the payload to Ollama with the settings the adapter fixes (see fix).
func (w *Worker) Execute(ctx context.Context, req *workerpb.ExecuteRequest) (*workerpb.ExecuteResponse, error) {
	body, err := w.fix(req.GetPayload())
	if err != nil {
		return &workerpb.ExecuteResponse{Status: http.StatusBadRequest, Payload: []byte(err.Error())}, nil
	}
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, w.cfg.URL+"/api/generate", bytes.NewReader(body))
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	hreq.Header.Set("Content-Type", "application/json")
	resp, err := w.client.Do(hreq)
	if err != nil {
		return nil, transportError(ctx, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return nil, transportError(ctx, err)
	}
	if resp.StatusCode >= 500 {
		return nil, status.Errorf(codes.Internal, "ollama: HTTP %d: %.200s", resp.StatusCode, raw)
	}
	return &workerpb.ExecuteResponse{Status: int32(resp.StatusCode), Payload: raw, TimingsMs: timings(raw)}, nil
}

// fix overwrites model, stream and options.num_thread, and drops keep_alive so Ollama keeps its own.
func (w *Worker) fix(payload []byte) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil || m == nil {
		return nil, errors.New("ollama adapter: payload must be a JSON object")
	}
	opts := map[string]any{}
	if o, ok := m["options"]; ok {
		if opts, ok = o.(map[string]any); !ok {
			return nil, errors.New("ollama adapter: options must be a JSON object")
		}
	}
	opts["num_thread"] = w.cfg.NumThread
	m["model"], m["stream"], m["options"] = w.cfg.Model, false, opts
	delete(m, "keep_alive")
	return json.Marshal(m)
}

// transportError reports a cancelled or timed-out call as such and anything else as UNAVAILABLE.
func transportError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	return status.Error(codes.Unavailable, fmt.Sprintf("ollama adapter: %v", err))
}

// timings returns Ollama's prompt and generation times in milliseconds, for diagnosis only.
func timings(raw []byte) map[string]int64 {
	var r struct {
		PromptEval int64 `json:"prompt_eval_duration"`
		Eval       int64 `json:"eval_duration"`
	}
	if json.Unmarshal(raw, &r) != nil {
		return nil
	}
	return map[string]int64{"prompt_eval": r.PromptEval / 1e6, "eval": r.Eval / 1e6}
}

// Health reports SERVING only while Ollama answers.
type Health struct {
	healthpb.UnimplementedHealthServer
	url    string
	client *http.Client
}

// NewHealth returns a health service for the Ollama endpoint at url.
func NewHealth(url string) *Health {
	return &Health{url: url, client: &http.Client{}}
}

// Check asks Ollama for its version within the caller's deadline.
func (h *Health) Check(ctx context.Context, _ *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	notServing := &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_NOT_SERVING}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.url+"/api/version", nil)
	if err != nil {
		return notServing, nil
	}
	resp, err := h.client.Do(req)
	if err != nil {
		return notServing, nil
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return notServing, nil
	}
	return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
}
