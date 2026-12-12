// Package calibrate measures how much each request class slows another on one worker.
package calibrate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	workerpb "github.com/nnviet06/worker-pool-control-plane/api/proto"
)

// Nonce is replaced in every payload by a random value, so the worker cannot reuse a past prompt.
const Nonce = "{{nonce}}"

// PingClass is the class sent with the ping payload.
const PingClass = "ping"

// Worker sends one request to the worker being calibrated; transport.Client implements it.
type Worker interface {
	Execute(ctx context.Context, class string, deadline time.Time, attemptTimeout time.Duration, payload []byte) (*workerpb.ExecuteResponse, error)
}

// Config describes one calibration run.
type Config struct {
	Classes  []string          // table order
	Payloads map[string][]byte // template per class, with Nonce somewhere in it
	Ping     []byte            // short request that shows the worker is idle
	Rounds   int
	N        int     // measured requests per case
	Busy     float64 // share of time the background slot is busy, in (0, 1]
	Timeout  time.Duration
	LeadIn   time.Duration // background runs this long before the first measured request
	PingMax  time.Duration // a ping slower than this means the worker is still busy
}

// Check returns an error for a config that cannot run.
func (c Config) Check() error {
	switch {
	case len(c.Classes) == 0:
		return errors.New("calibrate: no classes")
	case c.Rounds < 1 || c.N < 1:
		return errors.New("calibrate: rounds and n must be positive")
	case !(c.Busy > 0 && c.Busy <= 1):
		return errors.New("calibrate: busy must be in (0, 1]")
	case c.Timeout <= 0 || c.PingMax <= 0 || c.LeadIn < 0:
		return errors.New("calibrate: timeout and ping limit must be positive")
	case len(c.Ping) == 0:
		return errors.New("calibrate: a ping payload is required")
	}
	for _, cl := range c.Classes {
		if !bytes.Contains(c.Payloads[cl], []byte(Nonce)) {
			return fmt.Errorf("calibrate: payload of %s has no %s", cl, Nonce)
		}
	}
	return nil
}

// Request statuses.
const (
	StatusOK      = "ok"
	StatusError   = "error"
	StatusTimeout = "timeout"
)

// Request roles.
const (
	RoleWarmUp     = "warmup"
	RolePing       = "ping"
	RoleMeasured   = "measured"
	RoleBackground = "background"
)

// Record is one request, written as one JSONL line.
type Record struct {
	Round      int              `json:"round"`
	Measured   string           `json:"measured,omitempty"`   // class of the case's measured requests
	Background string           `json:"background,omitempty"` // class in the other slot, empty when alone
	Role       string           `json:"role"`
	Class      string           `json:"class"`
	Start      time.Time        `json:"start"`
	WallMs     float64          `json:"wall_ms"`
	Status     string           `json:"status"`
	Err        string           `json:"err,omitempty"`
	TimingsMs  map[string]int64 `json:"timings_ms,omitempty"`
	Invalid    string           `json:"invalid,omitempty"`
	PromptMs   float64          `json:"prompt_ms,omitempty"`  // worker-reported prompt time, for the reuse check
	EvalCount  *int             `json:"eval_count,omitempty"` // worker-reported generated tokens

	end time.Time
}

// Case is the measured requests of one class, alone or next to a background class.
type Case struct {
	Round      int
	Measured   string
	Background string  // empty when alone
	Busy       float64 // share of the measured window the background slot was busy
	Requests   []Record
}

// Run measures every case for cfg.Rounds rounds; rec receives every request as it ends.
func Run(ctx context.Context, w Worker, cfg Config, rec func(Record)) ([]Case, error) {
	if err := cfg.Check(); err != nil {
		return nil, err
	}
	var mu sync.Mutex
	locked := func(q Record) { mu.Lock(); defer mu.Unlock(); rec(q) }
	r := &runner{w: w, cfg: cfg, rec: locked, numPredict: map[string]int{}}
	for _, cl := range cfg.Classes {
		r.numPredict[cl] = numPredict(cfg.Payloads[cl])
	}
	if err := r.warmUp(ctx); err != nil {
		return nil, err
	}
	var cases []Case
	for round := 1; round <= cfg.Rounds; round++ {
		order := r.order()
		for _, c := range order {
			if err := r.waitIdle(ctx); err != nil {
				return cases, err
			}
			done, err := r.runCase(ctx, round, c[0], c[1])
			if err != nil {
				return cases, err
			}
			cases = append(cases, done)
		}
	}
	return cases, nil
}

type runner struct {
	w          Worker
	cfg        Config
	rec        func(Record)
	numPredict map[string]int // expected generated tokens per class, 0 when the payload sets none
}

// order returns every case of one round, alone and paired, in a random order.
func (r *runner) order() [][2]string {
	var out [][2]string
	for _, a := range r.cfg.Classes {
		out = append(out, [2]string{a, ""})
		for _, b := range r.cfg.Classes {
			out = append(out, [2]string{a, b})
		}
	}
	rand.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	return out
}

// warmUp waits for the model to load, then sends each class once.
func (r *runner) warmUp(ctx context.Context) error {
	if err := r.waitIdle(ctx); err != nil {
		return err
	}
	for _, cl := range r.cfg.Classes {
		if q := r.send(ctx, 0, RoleWarmUp, cl, "", ""); q.Status != StatusOK {
			return fmt.Errorf("calibrate: warm-up %s: %s %s", cl, q.Status, q.Err)
		}
	}
	return nil
}

const idleTries = 10

// waitIdle returns once a ping answers within PingMax, or an error after idleTries pings.
func (r *runner) waitIdle(ctx context.Context) error {
	for range idleTries {
		q := r.do(ctx, Record{Role: RolePing, Class: PingClass}, r.cfg.Ping)
		if q.Status == StatusOK && q.WallMs <= ms(r.cfg.PingMax) {
			return nil
		}
		if err := sleep(ctx, r.cfg.PingMax); err != nil {
			return err
		}
	}
	return errors.New("calibrate: worker not idle: pings stay slow or fail")
}

// runCase sends N requests of measured one at a time, with background in the other slot if set.
func (r *runner) runCase(ctx context.Context, round int, measured, background string) (Case, error) {
	c := Case{Round: round, Measured: measured, Background: background}
	var bg *backgroundLoop
	if background != "" {
		bg = r.startBackground(ctx, round, measured, background)
		if err := sleep(ctx, r.cfg.LeadIn); err != nil {
			bg.stop()
			return c, err
		}
	}
	for range r.cfg.N {
		c.Requests = append(c.Requests, r.send(ctx, round, RoleMeasured, measured, measured, background))
		if err := ctx.Err(); err != nil {
			break
		}
	}
	if bg != nil {
		intervals := bg.stop()
		c.Busy = busyShare(intervals, c.Requests[0].Start, c.Requests[len(c.Requests)-1].end)
	}
	return c, ctx.Err()
}

// backgroundLoop keeps at most one background request in flight, idle for a random gap after each.
type backgroundLoop struct {
	cancel context.CancelFunc
	done   chan struct{}

	mu        sync.Mutex
	intervals [][2]time.Time
}

func (r *runner) startBackground(ctx context.Context, round int, measured, class string) *backgroundLoop {
	ctx, cancel := context.WithCancel(ctx)
	bg := &backgroundLoop{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(bg.done)
		for ctx.Err() == nil {
			q := r.send(ctx, round, RoleBackground, class, measured, class)
			bg.mu.Lock()
			bg.intervals = append(bg.intervals, [2]time.Time{q.Start, q.end})
			bg.mu.Unlock()
			if sleep(ctx, gap(time.Duration(q.WallMs*float64(time.Millisecond)), r.cfg.Busy)) != nil {
				return
			}
		}
	}()
	return bg
}

// stop cancels the request in flight and returns when the loop has ended.
func (bg *backgroundLoop) stop() [][2]time.Time {
	bg.cancel()
	<-bg.done
	bg.mu.Lock()
	defer bg.mu.Unlock()
	return bg.intervals
}

// gap returns a random idle time with mean busyFor × (1/busy − 1), so the slot is busy that share.
func gap(busyFor time.Duration, busy float64) time.Duration {
	if busy >= 1 {
		return 0
	}
	return time.Duration(rand.ExpFloat64() * float64(busyFor) * (1/busy - 1))
}

// busyShare returns the share of [from, to] covered by the intervals.
func busyShare(intervals [][2]time.Time, from, to time.Time) float64 {
	window := to.Sub(from)
	if window <= 0 {
		return 0
	}
	var busy time.Duration
	for _, iv := range intervals {
		s, e := maxTime(iv[0], from), minTime(iv[1], to)
		if e.After(s) {
			busy += e.Sub(s)
		}
	}
	return float64(busy) / float64(window)
}

// send fills the class template with a fresh nonce, sends it and records the result.
func (r *runner) send(ctx context.Context, round int, role, class, measured, background string) Record {
	payload := bytes.ReplaceAll(r.cfg.Payloads[class], []byte(Nonce), fmt.Appendf(nil, "%016x", rand.Uint64()))
	q := r.do(ctx, Record{Round: round, Measured: measured, Background: background, Role: role, Class: class}, payload)
	if q.Status == StatusOK {
		q.Invalid = r.check(class, q)
	}
	if role != RoleBackground || ctx.Err() == nil {
		r.rec(q)
	}
	return q
}

// do sends one request and fills timing and status; it never returns an error itself.
func (r *runner) do(ctx context.Context, q Record, payload []byte) Record {
	q.Start = time.Now()
	resp, err := r.w.Execute(ctx, q.Class, q.Start.Add(r.cfg.Timeout), r.cfg.Timeout, payload)
	q.end = time.Now()
	q.WallMs = ms(q.end.Sub(q.Start))
	switch {
	case err == nil && resp.GetStatus() == 200:
		q.Status, q.TimingsMs = StatusOK, resp.GetTimingsMs()
		q.PromptMs, q.EvalCount = workerReport(resp.GetPayload())
	case err == nil:
		q.Status, q.Err = StatusError, fmt.Sprintf("status %d: %.200s", resp.GetStatus(), resp.GetPayload())
	case status.Code(err) == codes.DeadlineExceeded:
		q.Status, q.Err = StatusTimeout, err.Error()
	default:
		q.Status, q.Err = StatusError, err.Error()
	}
	if q.Role == RolePing {
		r.rec(q)
	}
	return q
}

// check returns why a finished request does not have its class's shape, or "" when it does.
func (r *runner) check(class string, q Record) string {
	want := r.numPredict[class]
	if want == 0 || q.EvalCount == nil || *q.EvalCount == want {
		return ""
	}
	return fmt.Sprintf("generated %d tokens, want %d", *q.EvalCount, want)
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// numPredict reads options.num_predict from a JSON template, or 0 when it has none.
func numPredict(template []byte) int {
	var t struct {
		Options struct {
			NumPredict int `json:"num_predict"`
		} `json:"options"`
	}
	json.Unmarshal(bytes.ReplaceAll(template, []byte(Nonce), []byte("0")), &t)
	return t.Options.NumPredict
}

// workerReport reads the prompt time and generated tokens an Ollama response reports, if any.
func workerReport(payload []byte) (float64, *int) {
	var r struct {
		PromptEval int64 `json:"prompt_eval_duration"`
		EvalCount  *int  `json:"eval_count"`
	}
	if json.Unmarshal(payload, &r) != nil {
		return 0, nil
	}
	return float64(r.PromptEval) / 1e6, r.EvalCount
}
