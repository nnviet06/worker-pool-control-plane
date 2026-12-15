// Package ingress is the proxy's HTTP side: admit, send to a worker, fail over once if allowed.
// It reads the X-Wpcp-* headers and maps the outcome to an HTTP status.
package ingress

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"slices"
	"strconv"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	workerpb "github.com/nnviet06/worker-pool-control-plane/api/proto"
	"github.com/nnviet06/worker-pool-control-plane/internal/admission"
	"github.com/nnviet06/worker-pool-control-plane/internal/pool"
	"github.com/nnviet06/worker-pool-control-plane/internal/queue"
)

const (
	headerClass          = "X-Wpcp-Class"
	headerDeadline       = "X-Wpcp-Deadline-Ms"
	headerAttemptTimeout = "X-Wpcp-Attempt-Timeout-Ms"
	headerSafeToFailover = "X-Wpcp-Safe-To-Failover"
)

// HeaderReason carries the queue.Reason of a 503 rejection.
const HeaderReason = "X-Wpcp-Reason"

var (
	errEjected  = errors.New("ingress: worker ejected during the attempt")
	errNoClient = errors.New("ingress: no client for worker")
)

// Admitter hands out reserved worker slots.
type Admitter interface {
	Acquire(ctx context.Context, class pool.Class, deadline time.Time) (*pool.Worker, error)
	AcquireFront(ctx context.Context, class pool.Class, deadline time.Time, failed *pool.Worker) (*pool.Worker, error)
	Release(w *pool.Worker, class pool.Class, rtt time.Duration, ok bool)
}

// Executor sends one attempt to one worker.
type Executor interface {
	Execute(ctx context.Context, class string, deadline time.Time, attemptTimeout time.Duration, payload []byte) (*workerpb.ExecuteResponse, error)
}

// Executors finds the client of a worker, which stays while the worker drains.
type Executors interface {
	Executor(w *pool.Worker) (Executor, bool)
}

// Health receives the outcome of real requests, so transport errors count toward ejection.
type Health interface {
	ReportFailure(w *pool.Worker)
	ReportSuccess(w *pool.Worker)
}

// Budget is the retry budget for failover.
type Budget interface {
	TryAcquire() bool
	Release()
}

// Timeouts are one class's default deadline and attempt timeout; zero takes the global value.
type Timeouts struct {
	Deadline       time.Duration
	AttemptTimeout time.Duration
}

// Config holds the header defaults and the smallest remaining budget worth a failover.
type Config struct {
	Deadline       time.Duration // global default, also for classes not in Classes
	AttemptTimeout time.Duration
	Classes        map[pool.Class]Timeouts
	SendFloor      time.Duration
	MaxBodyBytes   int64
}

// timeouts returns the default deadline and attempt timeout of class.
func (c Config) timeouts(class pool.Class) Timeouts {
	t := c.Classes[class]
	if t.Deadline == 0 {
		t.Deadline = c.Deadline
	}
	if t.AttemptTimeout == 0 {
		t.AttemptTimeout = c.AttemptTimeout
	}
	return t
}

// Validate checks the global defaults and those of every class, as each class resolves them.
func (c Config) Validate() error {
	check := func(name string, t Timeouts) error {
		switch {
		case t.Deadline <= 0 || t.AttemptTimeout <= 0:
			return fmt.Errorf("ingress: %s: deadline and attempt timeout must be positive", name)
		case t.AttemptTimeout >= t.Deadline:
			return fmt.Errorf("ingress: %s: attempt timeout %v must be below the deadline %v", name, t.AttemptTimeout, t.Deadline)
		case t.Deadline <= c.SendFloor:
			return fmt.Errorf("ingress: %s: deadline %v must be above the send floor %v", name, t.Deadline, c.SendFloor)
		}
		return nil
	}
	if err := check("default timeouts", Timeouts{c.Deadline, c.AttemptTimeout}); err != nil {
		return err
	}
	for _, class := range slices.Sorted(maps.Keys(c.Classes)) {
		if err := check("class "+string(class), c.timeouts(class)); err != nil {
			return err
		}
	}
	return nil
}

// Handler serves proxied requests.
type Handler struct {
	cfg     Config
	admit   Admitter
	workers Executors
	health  Health
	budget  Budget
}

// New returns a handler. workers finds each pool worker's client.
func New(cfg Config, a Admitter, workers Executors, h Health, b Budget) *Handler {
	return &Handler{cfg: cfg, admit: a, workers: workers, health: h, budget: b}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	arrival := time.Now()
	class := pool.Class(r.Header.Get(headerClass))
	if class == "" {
		class = pool.DefaultClass
	}
	def := h.cfg.timeouts(class)
	budget, err := millisHeader(r, headerDeadline, def.Deadline)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	attempt, err := millisHeader(r, headerAttemptTimeout, def.AttemptTimeout)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	// A default attempt timeout at or past the client's deadline only gives up failover on timeout.
	if r.Header.Get(headerAttemptTimeout) != "" && attempt >= budget {
		http.Error(w, headerAttemptTimeout+" must be below the deadline", http.StatusBadRequest)
		return
	}
	safe := r.Header.Get(headerSafeToFailover) == "true"
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, h.cfg.MaxBodyBytes))
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "cannot read request body", http.StatusBadRequest)
		return
	}

	deadline := arrival.Add(budget)
	ctx, cancel := context.WithDeadline(r.Context(), deadline)
	defer cancel()

	worker, err := h.admit.Acquire(ctx, class, deadline)
	if err != nil {
		writeRejection(w, err)
		return
	}
	resp, err := h.attempt(ctx, worker, class, deadline, attempt, body)
	if err != nil && safe && h.canFailover(err, deadline) {
		if !h.budget.TryAcquire() {
			writeRejection(w, &admission.RejectError{Reason: queue.ReasonFailoverBudget})
			return
		}
		defer h.budget.Release()
		failed := worker
		if worker, err = h.admit.AcquireFront(ctx, class, deadline, failed); err != nil {
			writeRejection(w, err)
			return
		}
		resp, err = h.attempt(ctx, worker, class, deadline, attempt, body)
	}
	if err != nil {
		writeWorkerError(w, err)
		return
	}
	code := int(resp.GetStatus())
	if code < 100 || code > 599 {
		http.Error(w, "worker returned an invalid status", http.StatusBadGateway)
		return
	}
	w.WriteHeader(code)
	w.Write(resp.GetPayload())
}

// attempt sends one try and frees the slot after; the call is cancelled if the worker is ejected.
func (h *Handler) attempt(ctx context.Context, worker *pool.Worker, class pool.Class, deadline time.Time, timeout time.Duration, body []byte) (resp *workerpb.ExecuteResponse, err error) {
	var rtt time.Duration
	// Only an answered call has a whole rtt; a cut one would read as fast service.
	defer func() { h.admit.Release(worker, class, rtt, err == nil) }()
	exec, ok := h.workers.Executor(worker)
	if !ok {
		return nil, errNoClient
	}

	actx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	down := worker.Down()
	go func() {
		select {
		case <-down:
			cancel(errEjected)
		case <-actx.Done():
		}
	}()

	sent := time.Now()
	resp, err = exec.Execute(actx, string(class), deadline, timeout, body)
	rtt = time.Since(sent)
	switch {
	case err == nil:
		h.health.ReportSuccess(worker)
	case errors.Is(context.Cause(actx), errEjected):
		return nil, errEjected
	case status.Code(err) == codes.Unavailable:
		h.health.ReportFailure(worker)
	}
	return resp, err
}

// canFailover allows a move after ejection, connection failure or timeout, with SendFloor left.
func (h *Handler) canFailover(err error, deadline time.Time) bool {
	if time.Until(deadline) <= h.cfg.SendFloor {
		return false
	}
	if errors.Is(err, errEjected) {
		return true
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded:
		return true
	}
	return false
}

// millisHeader reads a positive number of milliseconds, or returns def when the header is absent.
func millisHeader(r *http.Request, name string, def time.Duration) (time.Duration, error) {
	v := r.Header.Get(name)
	if v == "" {
		return def, nil
	}
	ms, err := strconv.ParseInt(v, 10, 64)
	if err != nil || ms <= 0 || ms > math.MaxInt64/int64(time.Millisecond) {
		return 0, errors.New(name + " must be a positive integer")
	}
	return time.Duration(ms) * time.Millisecond, nil
}

// writeRejection answers a request that was not sent to a worker.
func writeRejection(w http.ResponseWriter, err error) {
	var reason queue.Reason
	re, rejected := errors.AsType[*admission.RejectError](err)
	switch {
	case rejected:
		reason = re.Reason
	case errors.Is(err, context.DeadlineExceeded):
		reason = queue.ReasonDeadline
	case errors.Is(err, context.Canceled):
		return // the client is gone
	default:
		http.Error(w, "admission failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set(HeaderReason, string(reason))
	w.WriteHeader(http.StatusServiceUnavailable)
}

// writeWorkerError answers a failed last attempt: 504 if out of time, else 502, ejection included.
func writeWorkerError(w http.ResponseWriter, err error) {
	switch status.Code(err) {
	case codes.Canceled:
		return // the client is gone
	case codes.DeadlineExceeded:
		w.WriteHeader(http.StatusGatewayTimeout)
	default:
		w.WriteHeader(http.StatusBadGateway)
	}
}
