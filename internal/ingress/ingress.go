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

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	workerpb "github.com/nnviet06/worker-pool-control-plane/api/proto"
	"github.com/nnviet06/worker-pool-control-plane/internal/admission"
	"github.com/nnviet06/worker-pool-control-plane/internal/picker"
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

// Admitter hands out reserved worker slots, each with the placement choice that found it.
type Admitter interface {
	Acquire(ctx context.Context, class pool.Class, deadline time.Time) (*pool.Worker, picker.Choice, error)
	AcquireFront(ctx context.Context, class pool.Class, deadline time.Time, failed *pool.Worker) (*pool.Worker, picker.Choice, error)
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
	tracer  trace.Tracer
}

// New returns a handler. workers finds each pool worker's client; a nil tracer records nothing.
func New(cfg Config, a Admitter, workers Executors, h Health, b Budget, tr trace.Tracer) *Handler {
	if tr == nil {
		tr = noop.NewTracerProvider().Tracer("")
	}
	return &Handler{cfg: cfg, admit: a, workers: workers, health: h, budget: b, tracer: tr}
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

	ctx, span := h.tracer.Start(r.Context(), "wpcp.request", trace.WithSpanKind(trace.SpanKindServer),
		trace.WithTimestamp(arrival), trace.WithAttributes(
			attribute.String("wpcp.class", string(class)),
			attribute.Int64("wpcp.deadline_ms", budget.Milliseconds()),
			attribute.Bool("wpcp.safe_to_failover", safe)))
	code := 0
	defer func() { endRequest(span, code, w.Header().Get(HeaderReason)) }()

	deadline := arrival.Add(budget)
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	worker, err := h.acquire(ctx, class, deadline, nil)
	if err != nil {
		code = writeRejection(w, err)
		return
	}
	resp, err := h.attempt(ctx, worker, class, deadline, attempt, body, 1)
	if err != nil && safe && h.canFailover(err, deadline) {
		if !h.budget.TryAcquire() {
			code = writeRejection(w, &admission.RejectError{Reason: queue.ReasonFailoverBudget})
			return
		}
		defer h.budget.Release()
		if worker, err = h.acquire(ctx, class, deadline, worker); err != nil {
			code = writeRejection(w, err)
			return
		}
		resp, err = h.attempt(ctx, worker, class, deadline, attempt, body, 2)
	}
	if err != nil {
		code = writeWorkerError(w, err)
		return
	}
	code = int(resp.GetStatus())
	if code < 100 || code > 599 {
		code = http.StatusBadGateway
		http.Error(w, "worker returned an invalid status", code)
		return
	}
	w.WriteHeader(code)
	w.Write(resp.GetPayload())
}

// acquire takes a slot under a queue.wait span, placement as its child; a failover avoids failed.
func (h *Handler) acquire(ctx context.Context, class pool.Class, deadline time.Time, failed *pool.Worker) (*pool.Worker, error) {
	ctx, span := h.tracer.Start(ctx, "queue.wait", trace.WithAttributes(attribute.Bool("wpcp.failover", failed != nil)))
	defer span.End()
	var (
		w   *pool.Worker
		ch  picker.Choice
		err error
	)
	if failed == nil {
		w, ch, err = h.admit.Acquire(ctx, class, deadline)
	} else {
		w, ch, err = h.admit.AcquireFront(ctx, class, deadline, failed)
	}
	if err != nil {
		if reason, ok := rejectReason(err); ok {
			span.SetAttributes(attribute.String("wpcp.reason", string(reason)))
		}
		span.SetStatus(otelcodes.Error, err.Error())
		return nil, err
	}
	if span.IsRecording() {
		h.tracePick(ctx, ch)
	}
	return w, nil
}

// tracePick records ch as a placement.pick span under ctx, at the time the pick ran.
func (h *Handler) tracePick(ctx context.Context, ch picker.Choice) {
	attrs := []attribute.KeyValue{
		attribute.String("wpcp.chosen", ch.Chosen),
		attribute.Int("wpcp.compared", ch.Compared),
		attribute.Int("wpcp.tries", ch.Tries),
	}
	for i, c := range ch.Candidates[:ch.Compared] {
		key := "wpcp.candidate." + strconv.Itoa(i+1)
		attrs = append(attrs, attribute.String(key+".worker", c.ID))
		if ch.Compared == 2 {
			attrs = append(attrs, attribute.Float64(key+".score", c.Score))
		}
	}
	_, span := h.tracer.Start(ctx, "placement.pick", trace.WithTimestamp(ch.Start), trace.WithAttributes(attrs...))
	span.End(trace.WithTimestamp(ch.End))
}

// attempt sends try n and frees the slot after; the call is cancelled if the worker is ejected.
func (h *Handler) attempt(ctx context.Context, worker *pool.Worker, class pool.Class, deadline time.Time, timeout time.Duration, body []byte, n int) (resp *workerpb.ExecuteResponse, err error) {
	var rtt time.Duration
	// Only an answered call has a whole rtt; a cut one would read as fast service.
	defer func() { h.admit.Release(worker, class, rtt, err == nil) }()
	ctx, span := h.tracer.Start(ctx, "attempt", trace.WithAttributes(
		attribute.String("wpcp.worker", worker.ID()),
		attribute.Int("wpcp.attempt", n)))
	defer func() { endAttempt(span, resp, err) }()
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

// rejectReason returns the X-Wpcp-Reason a 503 gives for an admission error; false if none.
func rejectReason(err error) (queue.Reason, bool) {
	if re, ok := errors.AsType[*admission.RejectError](err); ok {
		return re.Reason, true
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return queue.ReasonDeadline, true
	}
	return "", false
}

// writeRejection answers a request that was not sent to a worker; returns the status, 0 if none.
func writeRejection(w http.ResponseWriter, err error) int {
	reason, ok := rejectReason(err)
	switch {
	case ok:
	case errors.Is(err, context.Canceled):
		return 0 // the client is gone
	default:
		http.Error(w, "admission failed", http.StatusInternalServerError)
		return http.StatusInternalServerError
	}
	w.Header().Set(HeaderReason, string(reason))
	w.WriteHeader(http.StatusServiceUnavailable)
	return http.StatusServiceUnavailable
}

// writeWorkerError answers a failed last attempt with 504 if out of time, else 502, and returns it.
func writeWorkerError(w http.ResponseWriter, err error) int {
	code := http.StatusBadGateway // ejection included
	switch status.Code(err) {
	case codes.Canceled:
		return 0 // the client is gone
	case codes.DeadlineExceeded:
		code = http.StatusGatewayTimeout
	}
	w.WriteHeader(code)
	return code
}

// endRequest notes the status written, or that the client left first, and ends span.
func endRequest(span trace.Span, code int, reason string) {
	switch {
	case code == 0:
		span.SetAttributes(attribute.Bool("wpcp.client_gone", true))
	case code == http.StatusServiceUnavailable && reason != "":
		span.SetAttributes(attribute.String("wpcp.reason", reason))
	}
	if code != 0 {
		span.SetAttributes(attribute.Int("http.response.status_code", code))
	}
	if code >= 500 {
		span.SetStatus(otelcodes.Error, http.StatusText(code))
	}
	span.End()
}

// endAttempt notes how attempt span's call ended, the gRPC code name if it failed, and ends it.
func endAttempt(span trace.Span, resp *workerpb.ExecuteResponse, err error) {
	switch {
	case err == nil:
		span.SetAttributes(attribute.String("wpcp.outcome", "ok"), attribute.Int("wpcp.worker_status", int(resp.GetStatus())))
	case errors.Is(err, errEjected):
		span.SetAttributes(attribute.String("wpcp.outcome", "ejected"))
		span.SetStatus(otelcodes.Error, err.Error())
	default:
		span.SetAttributes(attribute.String("wpcp.outcome", status.Code(err).String()))
		span.SetStatus(otelcodes.Error, err.Error())
	}
	span.End()
}
