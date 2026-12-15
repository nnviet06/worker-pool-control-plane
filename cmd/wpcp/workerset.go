package main

import (
	"context"
	"log"
	"sync"

	"github.com/nnviet06/worker-pool-control-plane/internal/admission"
	"github.com/nnviet06/worker-pool-control-plane/internal/discovery"
	"github.com/nnviet06/worker-pool-control-plane/internal/health"
	"github.com/nnviet06/worker-pool-control-plane/internal/ingress"
	"github.com/nnviet06/worker-pool-control-plane/internal/pool"
)

// workerMetrics keeps per-worker series for the workers in the set.
type workerMetrics interface {
	Track(id string)
	Forget(id string)
}

// client is one worker's connection: requests, probes, and Close once the worker has left.
type client interface {
	ingress.Executor
	health.Prober
	Close() error
}

type member struct {
	w    *pool.Worker
	addr string
}

// workerSet keeps the pool, the health checker, the clients and the limit bounds on one worker set.
type workerSet struct {
	ctx     context.Context
	cap     int
	dial    func(addr string) (client, error)
	pool    *pool.Pool
	checker *health.Checker
	ctrl    *admission.Controller
	bounds  func(workers, slots int)
	metrics workerMetrics

	mu      sync.RWMutex
	members map[string]member
	clients map[*pool.Worker]client // members and workers still draining
}

func newWorkerSet(ctx context.Context, cap int, dial func(string) (client, error), p *pool.Pool,
	checker *health.Checker, ctrl *admission.Controller, bounds func(workers, slots int), metrics workerMetrics) *workerSet {
	return &workerSet{
		ctx: ctx, cap: cap, dial: dial, pool: p, checker: checker, ctrl: ctrl, bounds: bounds, metrics: metrics,
		members: make(map[string]member), clients: make(map[*pool.Worker]client),
	}
}

// Apply makes the worker set eps: a new worker waits for its first good probe, a removed one drains.
func (s *workerSet) Apply(eps []discovery.Endpoint) {
	want := make(map[string]string, len(eps))
	for _, e := range eps {
		want[e.ID] = e.Addr
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// Removals go first, so an ID that moved to a new address is free to add again.
	for id, m := range s.members {
		if addr, ok := want[id]; !ok || addr != m.addr {
			s.removeLocked(id, m)
		}
	}
	for _, e := range eps {
		if _, ok := s.members[e.ID]; !ok {
			s.addLocked(e)
		}
	}
	s.bounds(len(s.members), len(s.members)*s.cap)
}

// addLocked dials e and adds it as a pending worker; s.mu must be held.
func (s *workerSet) addLocked(e discovery.Endpoint) {
	c, err := s.dial(e.Addr)
	if err != nil {
		log.Printf("wpcp: worker %s at %s left out: %v", e.ID, e.Addr, err)
		return
	}
	w := pool.NewPendingWorker(e.ID, s.cap)
	s.clients[w] = c // before the pool, so a request placed on w always finds its client
	s.members[e.ID] = member{w, e.Addr}
	s.metrics.Track(e.ID)
	s.checker.Add(s.ctx, w, c)
	s.pool.Add(w)
	log.Printf("wpcp: worker %s at %s added", e.ID, e.Addr)
}

// removeLocked takes m out of the set and closes its client once it drains; s.mu must be held.
func (s *workerSet) removeLocked(id string, m member) {
	// Health goes first: once it forgets m.w, nothing can eject it and cancel what drains.
	s.checker.Remove(m.w)
	s.metrics.Forget(id) // after health, so no ejection of m.w can count again
	s.ctrl.Remove(id)
	delete(s.members, id)
	log.Printf("wpcp: worker %s at %s removed", id, m.addr)
	go s.closeWhenIdle(m.w)
}

// closeWhenIdle closes w's client after its last request, which may still need it until then.
func (s *workerSet) closeWhenIdle(w *pool.Worker) {
	select {
	case <-w.Idle():
	case <-s.ctx.Done():
		return // Close takes it
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if c, ok := s.clients[w]; ok {
		c.Close()
		delete(s.clients, w)
	}
}

// Executor returns w's client, kept until w has drained.
func (s *workerSet) Executor(w *pool.Worker) (ingress.Executor, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	c, ok := s.clients[w]
	return c, ok
}

// Close closes every client, of members and of workers still draining.
func (s *workerSet) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for w, c := range s.clients {
		c.Close()
		delete(s.clients, w)
	}
}
