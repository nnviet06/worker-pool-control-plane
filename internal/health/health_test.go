package health

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nnviet06/worker-pool-control-plane/internal/pool"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

type clock struct{ ns atomic.Int64 }

func newClock() *clock {
	c := &clock{}
	c.ns.Store(t0.UnixNano())
	return c
}

func (c *clock) now() time.Time          { return time.Unix(0, c.ns.Load()) }
func (c *clock) advance(d time.Duration) { c.ns.Add(int64(d)) }

// prober fails while down is set.
type prober struct{ down atomic.Bool }

func (p *prober) Probe(context.Context) error {
	if p.down.Load() {
		return errors.New("down")
	}
	return nil
}

var cfg = Config{ProbeTimeout: time.Second, EjectAfter: 3, EjectFor: 5 * time.Second, EjectMax: 12 * time.Second}

func setup() (*Checker, *pool.Worker, *prober, *clock) {
	clk := newClock()
	c := NewChecker(cfg, clk.now)
	w, p := pool.NewWorker("a", 2), &prober{}
	c.Add(context.Background(), w, p)
	return c, w, p, clk
}

// targetOf returns the target tracking w.
func targetOf(c *Checker, w *pool.Worker) *target {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.targets[w.ID()]
}

func TestPendingWorkerAdmittedByFirstGoodProbe(t *testing.T) {
	c := NewChecker(cfg, newClock().now)
	w, p := pool.NewPendingWorker("a", 2), &prober{}
	p.down.Store(true)
	c.Add(context.Background(), w, p)
	c.probeAll(context.Background())
	if live(w) {
		t.Fatal("pending worker admitted on a failed probe")
	}
	p.down.Store(false)
	c.probeAll(context.Background())
	if !live(w) {
		t.Fatal("pending worker not admitted on a good probe")
	}
}

func TestAddProbesPendingWorkerAtOnce(t *testing.T) {
	c := NewChecker(cfg, newClock().now)
	w := pool.NewPendingWorker("a", 2)
	c.Add(context.Background(), w, &prober{})
	for deadline := time.Now().Add(time.Second); !live(w); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("pending worker not admitted without a tick")
		}
	}
}

func TestRemovedWorkerIsNeverEjected(t *testing.T) {
	c, w, p, _ := setup()
	tg := targetOf(c, w)
	c.Remove(w)
	for range 3 {
		c.ReportFailure(w)
	}
	p.down.Store(true)
	for range 3 {
		c.probeOne(context.Background(), tg) // a probe that started before Remove
	}
	if !live(w) {
		t.Fatal("removed worker ejected")
	}
}

func TestLateProbeDoesNotAdmitRemovedWorker(t *testing.T) {
	c := NewChecker(cfg, newClock().now)
	w, p := pool.NewPendingWorker("a", 2), &prober{}
	p.down.Store(true)
	c.Add(context.Background(), w, p)
	tg := targetOf(c, w)
	c.Remove(w)
	p.down.Store(false)
	c.probeOne(context.Background(), tg)
	if live(w) {
		t.Fatal("removed worker admitted by a late probe")
	}
}

func TestRemoveKeepsReplacement(t *testing.T) {
	c := NewChecker(cfg, newClock().now)
	old, repl := pool.NewWorker("a", 2), pool.NewWorker("a", 2)
	c.Add(context.Background(), old, &prober{})
	c.Add(context.Background(), repl, &prober{})
	c.Remove(old)
	if targetOf(c, repl) == nil {
		t.Fatal("removing the old worker dropped its replacement")
	}
}

func live(w *pool.Worker) bool { return w.Snapshot().Live }

func TestEjectsAfterConsecutiveFailures(t *testing.T) {
	c, w, _, _ := setup()
	c.ReportFailure(w)
	c.ReportFailure(w)
	c.ReportSuccess(w) // breaks the run
	c.ReportFailure(w)
	c.ReportFailure(w)
	if !live(w) {
		t.Fatal("ejected without three consecutive failures")
	}
	c.ReportFailure(w)
	if live(w) {
		t.Fatal("not ejected after three consecutive failures")
	}
}

func TestOnEjectCalledOncePerEjection(t *testing.T) {
	var ejected []string
	cfg := cfg
	cfg.OnEject = func(id string) { ejected = append(ejected, id) }
	c := NewChecker(cfg, newClock().now)
	w := pool.NewWorker("a", 2)
	c.Add(context.Background(), w, &prober{})
	for range 2 * cfg.EjectAfter {
		c.ReportFailure(w) // failures while ejected do not count
	}
	if len(ejected) != 1 || ejected[0] != "a" {
		t.Fatalf("OnEject calls = %v, want one for a", ejected)
	}
}

func TestProbeSuccessKeepsRequestFailures(t *testing.T) {
	c, w, _, _ := setup()
	c.ReportFailure(w)
	c.ReportFailure(w)
	c.probeAll(context.Background())
	c.ReportFailure(w)
	if live(w) {
		t.Fatal("a successful probe cleared request failures")
	}
}

func TestRequestSuccessKeepsProbeFailures(t *testing.T) {
	c, w, p, _ := setup()
	p.down.Store(true)
	c.probeAll(context.Background())
	c.probeAll(context.Background())
	c.ReportSuccess(w)
	c.probeAll(context.Background())
	if live(w) {
		t.Fatal("a successful request cleared probe failures")
	}
}

func TestRequestSuccessDoesNotReadmit(t *testing.T) {
	c, w, _, clk := setup()
	for range 3 {
		c.ReportFailure(w)
	}
	clk.advance(time.Minute)
	c.ReportSuccess(w)
	if live(w) {
		t.Fatal("re-admitted without a successful probe")
	}
}

func TestReadmitsAfterPeriodOnSuccessfulProbe(t *testing.T) {
	c, w, p, clk := setup()
	p.down.Store(true)
	for range 3 {
		c.probeAll(context.Background())
	}
	if live(w) {
		t.Fatal("not ejected by failing probes")
	}

	p.down.Store(false)
	clk.advance(4 * time.Second)
	c.probeAll(context.Background())
	if live(w) {
		t.Fatal("re-admitted before the ejection period ended")
	}
	clk.advance(time.Second)
	c.probeAll(context.Background())
	if !live(w) {
		t.Fatal("not re-admitted after the period and a successful probe")
	}
}

// ejectFor ejects w with request failures and checks it is re-admitted after exactly want.
func ejectFor(t *testing.T, c *Checker, w *pool.Worker, clk *clock, want time.Duration) {
	t.Helper()
	for range 3 {
		c.ReportFailure(w)
	}
	clk.advance(want - time.Millisecond)
	c.probeAll(context.Background())
	if live(w) {
		t.Fatalf("re-admitted before %v", want)
	}
	clk.advance(time.Millisecond)
	c.probeAll(context.Background())
	if !live(w) {
		t.Fatalf("not re-admitted after %v", want)
	}
}

func TestEjectionPeriodDoublesUpToMax(t *testing.T) {
	c, w, _, clk := setup()
	for _, want := range []time.Duration{5 * time.Second, 10 * time.Second, 12 * time.Second, 12 * time.Second} {
		ejectFor(t, c, w, clk, want)
	}
}

func TestEjectionPeriodStepsDownWhileLive(t *testing.T) {
	c, w, _, clk := setup()
	ejectFor(t, c, w, clk, 5*time.Second)
	ejectFor(t, c, w, clk, 10*time.Second)
	clk.advance(cfg.EjectMax - time.Millisecond) // short of one step: stays at 2 doublings
	ejectFor(t, c, w, clk, 12*time.Second)
	clk.advance(2 * cfg.EjectMax) // two steps: 3 doublings down to 1
	ejectFor(t, c, w, clk, 10*time.Second)
	clk.advance(3 * cfg.EjectMax) // three steps from 2 doublings stop at 0
	ejectFor(t, c, w, clk, 5*time.Second)
}

func TestConfigValidate(t *testing.T) {
	valid := cfg
	valid.Interval = 2 * time.Second
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	for name, mutate := range map[string]func(*Config){
		"zero interval":            func(c *Config) { c.Interval = 0 },
		"zero probe timeout":       func(c *Config) { c.ProbeTimeout = 0 },
		"probe timeout = interval": func(c *Config) { c.ProbeTimeout = c.Interval },
		"zero eject after":         func(c *Config) { c.EjectAfter = 0 },
		"zero eject for":           func(c *Config) { c.EjectFor = 0 },
		"zero eject max":           func(c *Config) { c.EjectMax = 0 },
		"eject for above max":      func(c *Config) { c.EjectFor = c.EjectMax + time.Second },
	} {
		c := valid
		mutate(&c)
		if c.Validate() == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestBudget(t *testing.T) {
	var inFlight atomic.Int64
	b := NewBudget(2, 0.5, func() int { return int(inFlight.Load()) })

	if !b.TryAcquire() || !b.TryAcquire() {
		t.Fatal("floor of 2 not available")
	}
	if b.TryAcquire() {
		t.Fatal("third place granted with 0 in flight")
	}
	inFlight.Store(6) // fraction gives 3
	if !b.TryAcquire() {
		t.Fatal("fraction place not granted")
	}
	if b.TryAcquire() {
		t.Fatal("place above fraction granted")
	}
	b.Release()
	if !b.TryAcquire() {
		t.Fatal("released place not granted again")
	}
}

func TestReportOnRemovedWorkerSparesReplacement(t *testing.T) {
	c := NewChecker(cfg, newClock().now)
	old, repl := pool.NewWorker("a", 2), pool.NewWorker("a", 2)
	c.Add(context.Background(), old, &prober{})
	c.Remove(old)
	c.Add(context.Background(), repl, &prober{})
	for range 3 {
		c.ReportFailure(old) // a request that drained on the old worker
	}
	if !live(repl) {
		t.Fatal("failures on the removed worker ejected its replacement")
	}
}
