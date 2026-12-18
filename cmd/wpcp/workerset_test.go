package main

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	workerpb "github.com/nnviet06/worker-pool-control-plane/api/proto"
	"github.com/nnviet06/worker-pool-control-plane/internal/admission"
	"github.com/nnviet06/worker-pool-control-plane/internal/discovery"
	"github.com/nnviet06/worker-pool-control-plane/internal/health"
	"github.com/nnviet06/worker-pool-control-plane/internal/ingress"
	"github.com/nnviet06/worker-pool-control-plane/internal/limiter"
	"github.com/nnviet06/worker-pool-control-plane/internal/picker"
	"github.com/nnviet06/worker-pool-control-plane/internal/pool"
	"github.com/nnviet06/worker-pool-control-plane/internal/queue"
)

var _ ingress.Executors = (*workerSet)(nil)

type fakeClient struct {
	addr   string
	closed atomic.Bool
}

func (*fakeClient) Execute(context.Context, string, time.Time, time.Duration, []byte) (*workerpb.ExecuteResponse, error) {
	return &workerpb.ExecuteResponse{Status: 200}, nil
}
func (*fakeClient) Probe(context.Context) error { return nil }
func (f *fakeClient) Close() error              { f.closed.Store(true); return nil }

type setEnv struct {
	set       *workerSet
	pool      *pool.Pool
	ctrl      *admission.Controller
	mu        sync.Mutex
	dialed    []*fakeClient
	tracked   []string
	forgotten []string
	workers   int // last bounds
	slots     int
}

func newSetEnv(t *testing.T) *setEnv {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	e := &setEnv{pool: pool.New()}
	checker := health.NewChecker(health.Config{ProbeTimeout: time.Second, EjectAfter: 3, EjectFor: time.Second, EjectMax: time.Second}, time.Now)
	e.ctrl = admission.New(e.pool, picker.New(e.pool, picker.LeastInFlight{}), limiter.NewStatic(1), queue.Config{Capacity: 4}, time.Now)
	dial := func(addr string) (client, error) {
		if addr == "bad" {
			return nil, errors.New("bad address")
		}
		c := &fakeClient{addr: addr}
		e.mu.Lock()
		e.dialed = append(e.dialed, c)
		e.mu.Unlock()
		return c, nil
	}
	bounds := func(workers, slots int) { e.workers, e.slots = workers, slots }
	e.set = newWorkerSet(ctx, 2, dial, e.pool, checker, e.ctrl, bounds, e)
	return e
}

func (e *setEnv) Track(id string)  { e.tracked = append(e.tracked, id) }
func (e *setEnv) Forget(id string) { e.forgotten = append(e.forgotten, id) }

func (e *setEnv) client(i int) *fakeClient {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.dialed[i]
}

func (e *setEnv) worker(t *testing.T, id string) *pool.Worker {
	t.Helper()
	for _, w := range e.pool.Workers() {
		if w.ID() == id {
			return w
		}
	}
	t.Fatalf("worker %s not in the pool", id)
	return nil
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(2 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatal(what)
}

func TestApplyAddsWorkersAfterTheirFirstProbe(t *testing.T) {
	e := newSetEnv(t)
	e.set.Apply([]discovery.Endpoint{ep("a", "addr-a"), ep("b", "addr-b"), ep("c", "bad")})
	if n := len(e.pool.Workers()); n != 2 {
		t.Fatalf("pool has %d workers, want 2 without the one that failed to dial", n)
	}
	if e.workers != 2 || e.slots != 4 {
		t.Fatalf("bounds = %d workers, %d slots; want 2, 4", e.workers, e.slots)
	}
	for _, id := range []string{"a", "b"} {
		w := e.worker(t, id)
		eventually(t, id+" not admitted by its first probe", func() bool { return w.Snapshot().Live })
		if _, ok := e.set.Executor(w); !ok {
			t.Fatalf("no client for %s", id)
		}
	}
}

func TestApplyDrainsRemovedWorker(t *testing.T) {
	e := newSetEnv(t)
	e.set.Apply([]discovery.Endpoint{ep("a", "addr-a")})
	a := e.worker(t, "a")
	eventually(t, "a not admitted", func() bool { return a.Snapshot().Live })
	held, _, err := e.ctrl.Acquire(context.Background(), "x", time.Now().Add(time.Minute))
	if err != nil || held != a {
		t.Fatalf("Acquire = %v, %v", held, err)
	}

	e.set.Apply([]discovery.Endpoint{ep("b", "addr-b")})
	if e.workers != 1 || e.slots != 2 {
		t.Fatalf("bounds = %d workers, %d slots; want 1, 2", e.workers, e.slots)
	}
	if !slices.Equal(e.tracked, []string{"a", "b"}) || !slices.Equal(e.forgotten, []string{"a"}) {
		t.Fatalf("tracked %v, forgotten %v; want a and b tracked, a forgotten", e.tracked, e.forgotten)
	}
	if !a.Snapshot().Live {
		t.Fatal("removed worker stopped being live: its running request would be cancelled")
	}
	if _, ok := e.set.Executor(a); !ok || e.client(0).closed.Load() {
		t.Fatal("client of a draining worker gone before its last request")
	}

	e.ctrl.Release(held, "x", 0, false)
	eventually(t, "client not closed after the drain", func() bool { return e.client(0).closed.Load() })
	eventually(t, "client still listed after the drain", func() bool {
		_, ok := e.set.Executor(a)
		return !ok
	})
}

func TestApplyReplacesMovedWorker(t *testing.T) {
	e := newSetEnv(t)
	e.set.Apply([]discovery.Endpoint{ep("a", "addr-1")})
	old := e.worker(t, "a")
	e.set.Apply([]discovery.Endpoint{ep("a", "addr-2")})
	repl := e.worker(t, "a")
	if repl == old || len(e.pool.Workers()) != 1 {
		t.Fatalf("worker a not replaced: pool = %v", e.pool.Workers())
	}
	if c := e.client(1); c.addr != "addr-2" {
		t.Fatalf("replacement dialed %s", c.addr)
	}
	eventually(t, "old client not closed", func() bool { return e.client(0).closed.Load() })
	if c, ok := e.set.Executor(repl); !ok || c != e.client(1) {
		t.Fatal("replacement does not use its own client")
	}
}

func TestApplySameSetChangesNothing(t *testing.T) {
	e := newSetEnv(t)
	eps := []discovery.Endpoint{ep("a", "addr-a")}
	e.set.Apply(eps)
	a := e.worker(t, "a")
	e.set.Apply(eps)
	if e.worker(t, "a") != a || len(e.dialed) != 1 {
		t.Fatal("applying the same set replaced a worker")
	}
}

func TestCloseClosesDrainingClients(t *testing.T) {
	e := newSetEnv(t)
	e.set.Apply([]discovery.Endpoint{ep("a", "addr-a")})
	a := e.worker(t, "a")
	eventually(t, "a not admitted", func() bool { return a.Snapshot().Live })
	if _, _, err := e.ctrl.Acquire(context.Background(), "x", time.Now().Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	e.set.Apply(nil)
	e.set.Close()
	if !e.client(0).closed.Load() {
		t.Fatal("Close left a draining worker's client open")
	}
}

func ep(id, addr string) discovery.Endpoint { return discovery.Endpoint{ID: id, Addr: addr} }
