package main

import (
	"context"
	"sync"
	"time"

	"github.com/nnviet06/worker-pool-control-plane/internal/picker/slowdown"
)

// model runs requests side by side; each moves slower while a class that slows it is running too.
type model struct {
	table *slowdown.Table // nil: no slowdown

	mu      sync.Mutex
	jobs    map[*job]struct{}
	last    time.Time     // when progress was last brought up to date
	changed chan struct{} // closed when a request starts or ends
}

type job struct {
	class string
	left  time.Duration // work left, as time running alone
}

func newModel(t *slowdown.Table) *model {
	return &model{table: t, jobs: make(map[*job]struct{}), changed: make(chan struct{})}
}

// run blocks until a request of class has done work, or ctx ends.
func (m *model) run(ctx context.Context, class string, work time.Duration) error {
	j := m.start(class, work, time.Now())
	defer func() { m.finish(j, time.Now()) }()
	for {
		d, changed := m.remaining(j, time.Now())
		if d <= 0 {
			return nil
		}
		t := time.NewTimer(d)
		select {
		case <-t.C:
		case <-changed:
			t.Stop()
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		}
	}
}

func (m *model) start(class string, work time.Duration, now time.Time) *job {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.advance(now)
	j := &job{class: class, left: work}
	m.jobs[j] = struct{}{}
	m.notify()
	return j
}

func (m *model) finish(j *job, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.advance(now)
	delete(m.jobs, j)
	m.notify()
}

// remaining returns how long j needs at the current speeds, and a channel closed when they change.
func (m *model) remaining(j *job, now time.Time) (time.Duration, <-chan struct{}) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.advance(now)
	return time.Duration(float64(j.left) * m.slow(j)), m.changed
}

// advance moves every request forward to now at its current speed.
func (m *model) advance(now time.Time) {
	elapsed := now.Sub(m.last)
	m.last = now
	if elapsed <= 0 {
		return
	}
	for j := range m.jobs {
		j.left -= time.Duration(float64(elapsed) / m.slow(j))
	}
}

// slow returns how many times slower j runs next to the other running requests.
func (m *model) slow(j *job) float64 {
	f := 1.0
	if m.table == nil {
		return f
	}
	for o := range m.jobs {
		if o != j {
			f *= m.table.Ratio(o.class, j.class)
		}
	}
	return f
}

func (m *model) notify() {
	close(m.changed)
	m.changed = make(chan struct{})
}
