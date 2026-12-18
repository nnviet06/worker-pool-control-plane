package ingress

import (
	"context"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	workerpb "github.com/nnviet06/worker-pool-control-plane/api/proto"
	"github.com/nnviet06/worker-pool-control-plane/internal/admission"
	"github.com/nnviet06/worker-pool-control-plane/internal/health"
	"github.com/nnviet06/worker-pool-control-plane/internal/limiter"
	"github.com/nnviet06/worker-pool-control-plane/internal/picker"
	"github.com/nnviet06/worker-pool-control-plane/internal/pool"
	"github.com/nnviet06/worker-pool-control-plane/internal/queue"
)

// fakeExec answers each attempt with fn and records the last call.
type fakeExec struct {
	fn func(ctx context.Context, call int) (*workerpb.ExecuteResponse, error)

	mu       sync.Mutex
	calls    int
	class    string
	deadline time.Time
	attempt  time.Duration
	payload  []byte
}

func (f *fakeExec) Execute(ctx context.Context, class string, deadline time.Time, attempt time.Duration, payload []byte) (*workerpb.ExecuteResponse, error) {
	f.mu.Lock()
	f.calls++
	call := f.calls
	f.class, f.deadline, f.attempt, f.payload = class, deadline, attempt, payload
	f.mu.Unlock()
	return f.fn(ctx, call)
}

func answer(resp *workerpb.ExecuteResponse) *fakeExec {
	return &fakeExec{fn: func(context.Context, int) (*workerpb.ExecuteResponse, error) { return resp, nil }}
}

func fail(code codes.Code) *fakeExec {
	return &fakeExec{fn: func(context.Context, int) (*workerpb.ExecuteResponse, error) {
		return nil, status.Error(code, "")
	}}
}

var ok = &workerpb.ExecuteResponse{Status: 200}

type fakeHealth struct {
	mu        sync.Mutex
	failures  int
	successes int
}

func (f *fakeHealth) ReportFailure(*pool.Worker) { f.mu.Lock(); f.failures++; f.mu.Unlock() }
func (f *fakeHealth) ReportSuccess(*pool.Worker) { f.mu.Lock(); f.successes++; f.mu.Unlock() }

// byID finds a worker's client by its ID.
type byID map[string]Executor

func (m byID) Executor(w *pool.Worker) (Executor, bool) {
	e, ok := m[w.ID()]
	return e, ok
}

type fakeBudget struct {
	mu   sync.Mutex
	room int
}

func (f *fakeBudget) TryAcquire() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.room == 0 {
		return false
	}
	f.room--
	return true
}

func (f *fakeBudget) Release() { f.mu.Lock(); f.room++; f.mu.Unlock() }

var cfg = Config{Deadline: 5 * time.Second, AttemptTimeout: 2 * time.Second, SendFloor: 10 * time.Millisecond, MaxBodyBytes: 16}

type env struct {
	h       *Handler
	ctrl    *admission.Controller
	health  *fakeHealth
	budget  *fakeBudget
	workers []*pool.Worker
}

// setup builds one worker with cap 1 per exec, named a, b, ...
func setup(execs ...*fakeExec) *env {
	return setupWith(cfg, execs...)
}

// setupWith is setup with handler config c.
func setupWith(c Config, execs ...*fakeExec) *env {
	e := &env{health: &fakeHealth{}, budget: &fakeBudget{room: 1}}
	execsByID := make(byID, len(execs))
	for i, exec := range execs {
		w := pool.NewWorker(string(rune('a'+i)), 1)
		e.workers = append(e.workers, w)
		execsByID[w.ID()] = exec
	}
	p := pool.New(e.workers...)
	e.ctrl = admission.New(p, picker.New(p, picker.LeastInFlight{}), limiter.NewStatic(len(execs)),
		queue.Config{Capacity: 1}, time.Now)
	e.h = New(c, e.ctrl, execsByID, e.health, e.budget, nil)
	return e
}

func serve(h http.Handler, body string, headers map[string]string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	return rec
}

var safe = map[string]string{headerSafeToFailover: "true"}

func TestPassesWorkerResponseThrough(t *testing.T) {
	exec := answer(&workerpb.ExecuteResponse{Status: 201, Payload: []byte("done")})
	e := setup(exec)
	rec := serve(e.h, "job", map[string]string{headerClass: "prefill", headerAttemptTimeout: "300"})

	if rec.Code != 201 || rec.Body.String() != "done" {
		t.Fatalf("got %d %q", rec.Code, rec.Body.String())
	}
	if exec.class != "prefill" || exec.attempt != 300*time.Millisecond || string(exec.payload) != "job" {
		t.Fatalf("worker got class %q, attempt %v, payload %q", exec.class, exec.attempt, exec.payload)
	}
	if e.ctrl.InFlight() != 0 || e.health.successes != 1 {
		t.Fatalf("in flight %d, successes reported %d", e.ctrl.InFlight(), e.health.successes)
	}
}

func TestDefaultsWithoutHeaders(t *testing.T) {
	exec := answer(ok)
	serve(setup(exec).h, "", nil)
	if exec.class != string(pool.DefaultClass) || exec.attempt != cfg.AttemptTimeout {
		t.Fatalf("worker got class %q, attempt %v", exec.class, exec.attempt)
	}
}

func TestClassDefaults(t *testing.T) {
	c := cfg
	c.Classes = map[pool.Class]Timeouts{
		"prefill": {Deadline: 21 * time.Second, AttemptTimeout: 20 * time.Second},
		"decode":  {Deadline: 39 * time.Second},
	}
	for _, tc := range []struct {
		class             string
		deadline, attempt time.Duration
	}{
		{"prefill", 21 * time.Second, 20 * time.Second},
		{"decode", 39 * time.Second, cfg.AttemptTimeout},
		{"other", cfg.Deadline, cfg.AttemptTimeout},
	} {
		exec := answer(ok)
		sent := time.Now()
		serve(setupWith(c, exec).h, "", map[string]string{headerClass: tc.class})
		if budget := exec.deadline.Sub(sent); budget < tc.deadline || budget > tc.deadline+time.Second {
			t.Errorf("%s: deadline %v after arrival, want %v", tc.class, budget, tc.deadline)
		}
		if exec.attempt != tc.attempt {
			t.Errorf("%s: attempt %v, want %v", tc.class, exec.attempt, tc.attempt)
		}
	}
}

func TestHeadersOverrideClassDefaults(t *testing.T) {
	c := cfg
	c.Classes = map[pool.Class]Timeouts{"prefill": {Deadline: 21 * time.Second, AttemptTimeout: 20 * time.Second}}
	exec := answer(ok)
	serve(setupWith(c, exec).h, "", map[string]string{headerClass: "prefill", headerDeadline: "900", headerAttemptTimeout: "800"})
	if exec.attempt != 800*time.Millisecond || time.Until(exec.deadline) > 900*time.Millisecond {
		t.Fatalf("attempt %v, deadline in %v", exec.attempt, time.Until(exec.deadline))
	}
}

func TestDefaultAttemptPastClientDeadline(t *testing.T) {
	exec := answer(ok)
	rec := serve(setup(exec).h, "", map[string]string{headerDeadline: "1000"})
	if rec.Code != http.StatusOK || exec.attempt != cfg.AttemptTimeout {
		t.Fatalf("status %d, attempt %v, want 200 and the default %v", rec.Code, exec.attempt, cfg.AttemptTimeout)
	}
}

func TestValidate(t *testing.T) {
	s := time.Second
	valid := Config{Deadline: 5 * s, AttemptTimeout: 3 * s, SendFloor: 50 * time.Millisecond,
		Classes: map[pool.Class]Timeouts{"prefill": {21 * s, 20 * s}, "decode": {Deadline: 39 * s}}}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid config: %v", err)
	}
	for name, change := range map[string]func(c *Config){
		"global attempt at deadline":   func(c *Config) { c.AttemptTimeout = c.Deadline },
		"global deadline not positive": func(c *Config) { c.Deadline = 0 },
		"class attempt above deadline": func(c *Config) { c.Classes["prefill"] = Timeouts{21 * s, 22 * s} },
		"class deadline under global attempt": func(c *Config) {
			c.Classes["decode"] = Timeouts{Deadline: 2 * s}
		},
		"class attempt negative": func(c *Config) { c.Classes["prefill"] = Timeouts{21 * s, -s} },
		"deadline at send floor": func(c *Config) { c.SendFloor = 21 * s },
	} {
		c := valid
		c.Classes = maps.Clone(valid.Classes)
		change(&c)
		if err := c.Validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestBadRequests(t *testing.T) {
	h := setup(answer(ok)).h
	for name, tc := range map[string]struct {
		body    string
		headers map[string]string
		want    int
	}{
		"deadline not a number":    {"", map[string]string{headerDeadline: "soon"}, http.StatusBadRequest},
		"deadline not positive":    {"", map[string]string{headerDeadline: "0"}, http.StatusBadRequest},
		"deadline overflows":       {"", map[string]string{headerDeadline: "99999999999999"}, http.StatusBadRequest},
		"attempt not below budget": {"", map[string]string{headerDeadline: "100", headerAttemptTimeout: "100"}, http.StatusBadRequest},
		"body too large":           {strings.Repeat("x", 17), nil, http.StatusRequestEntityTooLarge},
	} {
		if rec := serve(h, tc.body, tc.headers); rec.Code != tc.want {
			t.Errorf("%s: status %d, want %d", name, rec.Code, tc.want)
		}
	}
}

func TestRejectionCarriesReason(t *testing.T) {
	e := setup(answer(ok))
	e.workers[0].SetLive(false)
	rec := serve(e.h, "", nil)
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get(HeaderReason) != string(queue.ReasonNoWorker) {
		t.Fatalf("got %d reason %q", rec.Code, rec.Header().Get(HeaderReason))
	}
}

func TestWorkerErrorsWithoutFailover(t *testing.T) {
	for _, tc := range []struct {
		code     codes.Code
		want     int
		failures int
	}{
		{codes.DeadlineExceeded, http.StatusGatewayTimeout, 0},
		{codes.Unavailable, http.StatusBadGateway, 1},
		{codes.Internal, http.StatusBadGateway, 0},
	} {
		e := setup(fail(tc.code))
		rec := serve(e.h, "", nil)
		if rec.Code != tc.want || rec.Header().Get(HeaderReason) != "" {
			t.Errorf("%v: got %d reason %q, want %d and no reason", tc.code, rec.Code, rec.Header().Get(HeaderReason), tc.want)
		}
		if e.ctrl.InFlight() != 0 || e.health.failures != tc.failures {
			t.Errorf("%v: in flight %d, failures reported %d, want %d", tc.code, e.ctrl.InFlight(), e.health.failures, tc.failures)
		}
	}
}

func TestInvalidWorkerStatus(t *testing.T) {
	if rec := serve(setup(answer(&workerpb.ExecuteResponse{Status: 0})).h, "", nil); rec.Code != http.StatusBadGateway {
		t.Fatalf("status %d, want 502", rec.Code)
	}
}

func TestFailoverAfterTransportError(t *testing.T) {
	exec := &fakeExec{fn: func(_ context.Context, call int) (*workerpb.ExecuteResponse, error) {
		if call == 1 {
			return nil, status.Error(codes.Unavailable, "")
		}
		return ok, nil
	}}
	e := setup(exec, exec)
	rec := serve(e.h, "", safe)
	if rec.Code != http.StatusOK || exec.calls != 2 {
		t.Fatalf("got %d after %d calls, want 200 after 2", rec.Code, exec.calls)
	}
	if e.budget.room != 1 || e.ctrl.InFlight() != 0 {
		t.Fatalf("budget room %d, in flight %d after failover", e.budget.room, e.ctrl.InFlight())
	}
}

func TestFailoverAvoidsFailedWorker(t *testing.T) {
	broken := fail(codes.Unavailable)
	e := setup(broken, answer(ok))
	for range 20 {
		if rec := serve(e.h, "", safe); rec.Code != http.StatusOK {
			t.Fatalf("got %d, want 200: the second attempt went back to the failed worker", rec.Code)
		}
	}
	if broken.calls == 0 {
		t.Fatal("the broken worker was never tried, the test proved nothing")
	}
}

func TestWorkerErrorIsNotFailedOver(t *testing.T) {
	exec := fail(codes.Internal)
	rec := serve(setup(exec, exec).h, "", safe)
	if rec.Code != http.StatusBadGateway || exec.calls != 1 {
		t.Fatalf("got %d after %d calls, want 502 after 1", rec.Code, exec.calls)
	}
}

func TestFailoverBudgetSpent(t *testing.T) {
	e := setup(fail(codes.Unavailable), fail(codes.Unavailable))
	e.budget.room = 0
	rec := serve(e.h, "", safe)
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get(HeaderReason) != string(queue.ReasonFailoverBudget) {
		t.Fatalf("got %d reason %q", rec.Code, rec.Header().Get(HeaderReason))
	}
}

func TestEjectionCancelsAttemptAndFailsOver(t *testing.T) {
	started := make(chan struct{})
	exec := &fakeExec{fn: func(ctx context.Context, call int) (*workerpb.ExecuteResponse, error) {
		if call == 1 {
			close(started)
			<-ctx.Done()
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		return ok, nil
	}}
	e := setup(exec, exec)
	done := make(chan *httptest.ResponseRecorder)
	go func() { done <- serve(e.h, "", safe) }()

	<-started
	for _, w := range e.workers {
		if w.Snapshot().InFlight == 1 {
			w.SetLive(false)
		}
	}
	if rec := <-done; rec.Code != http.StatusOK || exec.calls != 2 {
		t.Fatalf("got %d after %d calls, want 200 after 2", rec.Code, exec.calls)
	}
}

// TestBudgetFloorCoversOneWorkerDeath has a stopped worker send EjectAfter + cap - 1 failovers.
func TestBudgetFloorCoversOneWorkerDeath(t *testing.T) {
	const ejectAfter, cap = 3, 2
	for _, tc := range []struct{ floor, rejected int }{{2, 2}, {3, 1}, {ejectAfter + cap - 1, 0}} {
		a, b := pool.NewWorker("a", cap), pool.NewWorker("b", cap)
		p := pool.New(a, b)
		ctrl := admission.New(p, picker.New(p, picker.LeastInFlight{}), limiter.NewStatic(2*cap),
			queue.Config{Capacity: 8}, time.Now)
		checker := health.NewChecker(health.Config{EjectAfter: ejectAfter, EjectFor: time.Minute, EjectMax: time.Minute}, time.Now)
		checker.Add(context.Background(), a, nil)
		checker.Add(context.Background(), b, nil)

		// a fails its first cap calls on stopA1, the rest on stopA2; b holds every call until freeB.
		stopA1, stopA2, freeB := make(chan struct{}), make(chan struct{}), make(chan struct{})
		execA := &fakeExec{fn: func(ctx context.Context, call int) (*workerpb.ExecuteResponse, error) {
			gate := stopA1
			if call > cap {
				gate = stopA2
			}
			select {
			case <-gate:
			case <-ctx.Done():
			}
			return nil, status.Error(codes.Unavailable, "")
		}}
		execB := &fakeExec{fn: func(ctx context.Context, _ int) (*workerpb.ExecuteResponse, error) {
			select {
			case <-freeB:
				return ok, nil
			case <-ctx.Done():
				return nil, status.FromContextError(ctx.Err()).Err()
			}
		}}
		h := New(cfg, ctrl, byID{"a": execA, "b": execB}, checker,
			health.NewBudget(tc.floor, 0.1, ctrl.InFlight), nil)

		var results []chan *httptest.ResponseRecorder
		send := func() {
			ch := make(chan *httptest.ResponseRecorder, 1)
			go func() { ch <- serve(h, "", safe) }()
			results = append(results, ch)
		}
		finished := func() (n int) {
			for _, ch := range results {
				n += len(ch)
			}
			return n
		}

		for range 2 * cap {
			send()
			want := len(results)
			waitFor(t, func() bool { return ctrl.InFlight() == want })
		}
		if a.Snapshot().InFlight != cap {
			t.Fatalf("a holds %d requests, want %d", a.Snapshot().InFlight, cap)
		}
		close(stopA1) // both fail over and wait at the head: b is full
		waitFor(t, func() bool { return ctrl.Stats().Queued == cap })

		for range cap { // a looks idle and is not yet ejected
			send()
		}
		waitFor(t, func() bool { execA.mu.Lock(); defer execA.mu.Unlock(); return execA.calls == 2*cap })
		close(stopA2) // the first of these ejects a
		// Every failover is now waiting or rejected; free b only then, so no budget is given back early.
		waitFor(t, func() bool { return ctrl.Stats().Queued+finished() == 2*cap })
		if a.Snapshot().Live {
			t.Fatal("a still live")
		}
		close(freeB)

		rejected := 0
		for _, ch := range results {
			rec := <-ch
			switch {
			case rec.Code == http.StatusOK:
			case rec.Code == http.StatusServiceUnavailable && rec.Header().Get(HeaderReason) == string(queue.ReasonFailoverBudget):
				rejected++
			default:
				t.Fatalf("floor %d: got %d reason %q", tc.floor, rec.Code, rec.Header().Get(HeaderReason))
			}
		}
		if rejected != tc.rejected {
			t.Errorf("floor %d: %d rejected as failover_budget, want %d", tc.floor, rejected, tc.rejected)
		}
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(2 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatal("condition not met within 2s")
}
