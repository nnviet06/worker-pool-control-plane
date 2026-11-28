// Package health decides which workers are live: it probes each worker on an interval, counts
// consecutive failures from probes and real requests, and ejects a worker after too many.
package health

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"

	"github.com/nnviet06/worker-pool-control-plane/internal/pool"
)

// Prober checks one worker. It returns nil when the worker can serve.
type Prober interface {
	Probe(ctx context.Context) error
}

// Config sets probing and ejection.
type Config struct {
	Interval     time.Duration
	ProbeTimeout time.Duration
	// EjectAfter is the number of consecutive failures that ejects a worker.
	EjectAfter int
	// EjectFor is the first ejection period, doubled on each further ejection up to EjectMax.
	EjectFor time.Duration
	EjectMax time.Duration
}

// Validate rejects settings that would eject on nothing, never re-admit, or divide by zero.
func (c Config) Validate() error {
	switch {
	case c.Interval <= 0:
		return errors.New("health: Interval must be positive")
	case c.ProbeTimeout <= 0 || c.ProbeTimeout >= c.Interval:
		return errors.New("health: ProbeTimeout must be positive and below Interval")
	case c.EjectAfter < 1:
		return errors.New("health: EjectAfter must be at least 1")
	case c.EjectFor <= 0 || c.EjectFor > c.EjectMax:
		return errors.New("health: EjectFor must be positive and at most EjectMax")
	}
	return nil
}

// Checker tracks the health of every worker in the pool.
type Checker struct {
	cfg Config
	now func() time.Time

	mu      sync.Mutex
	targets map[string]*target
}

// target counts probe and request failures apart, so a success on one side never hides the other.
type target struct {
	worker          *pool.Worker
	probe           Prober
	probeFailures   int
	requestFailures int
	ejections       int
	ejectedUntil    time.Time // zero while the worker is not ejected
	liveSince       time.Time // when the worker was last re-admitted
}

// NewChecker returns a checker with no workers. now is the clock; pass time.Now outside tests.
func NewChecker(cfg Config, now func() time.Time) *Checker {
	return &Checker{cfg: cfg, now: now, targets: make(map[string]*target)}
}

// Add starts tracking w, probed through p.
func (c *Checker) Add(w *pool.Worker, p Prober) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.targets[w.ID()] = &target{worker: w, probe: p}
}

// Run probes every worker each interval until ctx ends.
func (c *Checker) Run(ctx context.Context) {
	t := time.NewTicker(c.cfg.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.probeAll(ctx)
		}
	}
}

// ReportFailure records a transport error on a real request to worker id.
func (c *Checker) ReportFailure(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if t, ok := c.targets[id]; ok {
		c.failLocked(t, &t.requestFailures)
	}
}

// ReportSuccess records a completed request to worker id. Only a probe re-admits a worker.
func (c *Checker) ReportSuccess(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if t, ok := c.targets[id]; ok {
		t.requestFailures = 0
	}
}

// probeAll probes every worker in parallel, so one hung worker delays no other past ProbeTimeout.
func (c *Checker) probeAll(ctx context.Context) {
	c.mu.Lock()
	targets := make([]*target, 0, len(c.targets))
	for _, t := range c.targets {
		targets = append(targets, t)
	}
	c.mu.Unlock()

	var wg sync.WaitGroup
	for _, t := range targets {
		wg.Go(func() {
			pctx, cancel := context.WithTimeout(ctx, c.cfg.ProbeTimeout)
			err := t.probe.Probe(pctx)
			cancel()
			c.mu.Lock()
			defer c.mu.Unlock()
			if err != nil {
				c.failLocked(t, &t.probeFailures)
			} else {
				c.probeSucceededLocked(t)
			}
		})
	}
	wg.Wait()
}

// failLocked adds one to failures, a counter of t, and ejects at EjectAfter; ignored while ejected.
func (c *Checker) failLocked(t *target, failures *int) {
	if !t.ejectedUntil.IsZero() {
		return
	}
	*failures++
	if *failures < c.cfg.EjectAfter {
		return
	}
	// Each EjectMax the worker stayed live since re-admission takes one doubling off the period.
	if t.ejections > 0 {
		t.ejections = max(t.ejections-int(c.now().Sub(t.liveSince)/c.cfg.EjectMax), 0)
	}
	d := c.cfg.EjectFor
	for range t.ejections {
		if d >= c.cfg.EjectMax {
			break
		}
		d *= 2
	}
	d = min(d, c.cfg.EjectMax)
	t.ejections++
	t.probeFailures, t.requestFailures = 0, 0
	t.ejectedUntil = c.now().Add(d)
	t.worker.SetLive(false)
	log.Printf("health: ejected %s for %v", t.worker.ID(), d)
}

// probeSucceededLocked resets probe failures and re-admits an ejected worker whose period is over.
func (c *Checker) probeSucceededLocked(t *target) {
	t.probeFailures = 0
	if t.ejectedUntil.IsZero() || c.now().Before(t.ejectedUntil) {
		return
	}
	t.ejectedUntil = time.Time{}
	t.liveSince = c.now()
	t.worker.SetLive(true)
	log.Printf("health: re-admitted %s", t.worker.ID())
}
