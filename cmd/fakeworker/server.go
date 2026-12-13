package main

import (
	"context"
	"net/http"
	"time"

	"google.golang.org/grpc/status"

	workerpb "github.com/nnviet06/worker-pool-control-plane/api/proto"
	"github.com/nnviet06/worker-pool-control-plane/internal/picker/slowdown"
)

// server answers Execute after a latency per class, slowed by its neighbours, at most cap at once.
// A request over the cap waits for a slot, as Ollama queues it, until its deadline.
type server struct {
	workerpb.UnimplementedWorkerServer
	latency latencyFlag
	model   *model
	slots   chan struct{}
}

func newServer(latency latencyFlag, capacity int, table *slowdown.Table) *server {
	return &server{latency: latency, model: newModel(table), slots: make(chan struct{}, capacity)}
}

func (s *server) Execute(ctx context.Context, req *workerpb.ExecuteRequest) (*workerpb.ExecuteResponse, error) {
	select {
	case s.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	defer func() { <-s.slots }()

	start := time.Now()
	if err := s.model.run(ctx, req.GetClass(), s.latency.of(req.GetClass())); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	return &workerpb.ExecuteResponse{
		Status:    http.StatusOK,
		Payload:   req.GetPayload(),
		TimingsMs: map[string]int64{"service": time.Since(start).Milliseconds()},
	}, nil
}
