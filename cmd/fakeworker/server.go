package main

import (
	"context"
	"net/http"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	workerpb "github.com/nnviet06/worker-pool-control-plane/api/proto"
	"github.com/nnviet06/worker-pool-control-plane/internal/picker/slowdown"
)

// server answers Execute after a latency per class, slowed by its neighbours, at most cap at once.
// It rejects the rest: the proxy holds the cap, so an overflow means a proxy bug.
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
	default:
		return nil, status.Error(codes.ResourceExhausted, "fakeworker: over cap")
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
