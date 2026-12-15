// Package pool holds each worker's control-plane state: in-flight requests per class and liveness.
// One mutex per worker guards both; the worker set itself changes at runtime.
package pool

import (
	"slices"
	"sync"
	"sync/atomic"
)

// Class is the request class used for scoring and per-class accounting.
type Class string

// DefaultClass is the class of a request that does not name one.
const DefaultClass Class = "default"

// State is a copy of one worker's state, safe to read without the worker's lock.
type State struct {
	ID       string
	Live     bool
	Cap      int
	InFlight int
	ByClass  map[Class]int
}

// Free reports whether the worker is live and below its cap.
func (s State) Free() bool { return s.Live && s.InFlight < s.Cap }

// Worker is the state of one worker. Use NewWorker to create one.
type Worker struct {
	id  string
	cap int

	idle chan struct{} // closed once the worker is retired with nothing in flight

	mu       sync.Mutex
	live     bool
	retired  bool
	down     chan struct{} // closed when the worker stops being live
	inFlight int
	byClass  map[Class]int
}

// NewWorker returns a live worker with no requests in flight.
func NewWorker(id string, cap int) *Worker {
	return &Worker{
		id: id, cap: cap, idle: make(chan struct{}),
		live: true, down: make(chan struct{}), byClass: make(map[Class]int),
	}
}

// NewPendingWorker returns a worker that is not live yet, for one that has not passed a probe.
func NewPendingWorker(id string, cap int) *Worker {
	w := NewWorker(id, cap)
	w.live = false
	close(w.down)
	return w
}

// ID returns the worker's identifier.
func (w *Worker) ID() string { return w.id }

// Reserve takes a slot for class c if the worker is live, not retired and below its cap.
func (w *Worker) Reserve(c Class) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.live || w.retired || w.inFlight >= w.cap {
		return false
	}
	w.inFlight++
	w.byClass[c]++
	return true
}

// Release frees a Reserve slot and reports whether the worker is retired; a slot never taken panics.
func (w *Worker) Release(c Class) (retired bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.byClass[c] == 0 {
		panic("pool: release of class " + string(c) + " with nothing in flight on " + w.id)
	}
	w.inFlight--
	w.byClass[c]--
	if w.byClass[c] == 0 {
		delete(w.byClass, c)
	}
	if w.retired && w.inFlight == 0 {
		close(w.idle)
	}
	return w.retired
}

// Retire stops new reservations and returns the slots still reserved; a second call returns 0.
func (w *Worker) Retire() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.retired {
		return 0
	}
	w.retired = true
	// No slot can be taken after this, so either here or the last Release closes idle, once.
	if w.inFlight == 0 {
		close(w.idle)
	}
	return w.inFlight
}

// Idle returns a channel closed once the worker is retired and its last slot is released.
func (w *Worker) Idle() <-chan struct{} { return w.idle }

// SetLive marks the worker live or not. Going down closes Down; in-flight slots stay reserved.
func (w *Worker) SetLive(live bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if live == w.live {
		return
	}
	w.live = live
	if live {
		w.down = make(chan struct{})
	} else {
		close(w.down)
	}
}

// Down returns a channel closed when the worker goes down; a running request watches it.
func (w *Worker) Down() <-chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.down
}

// Snapshot returns a copy of the worker's state.
func (w *Worker) Snapshot() State {
	w.mu.Lock()
	defer w.mu.Unlock()
	byClass := make(map[Class]int, len(w.byClass))
	for c, n := range w.byClass {
		byClass[c] = n
	}
	return State{ID: w.id, Live: w.live, Cap: w.cap, InFlight: w.inFlight, ByClass: byClass}
}

// Pool is the current set of workers; a change replaces the list, so readers never take a lock.
type Pool struct {
	mu      sync.Mutex // serializes Add and Remove
	workers atomic.Pointer[[]*Worker]
}

// New returns a pool of the given workers.
func New(workers ...*Worker) *Pool {
	p := &Pool{}
	ws := slices.Clone(workers)
	p.workers.Store(&ws)
	return p
}

// Workers returns the workers in the pool now. The slice must not be modified.
func (p *Pool) Workers() []*Worker { return *p.workers.Load() }

// Add puts w in the pool; an ID already in the pool is a caller bug and panics.
func (p *Pool) Add(w *Worker) {
	p.mu.Lock()
	defer p.mu.Unlock()
	old := *p.workers.Load()
	if slices.ContainsFunc(old, func(x *Worker) bool { return x.id == w.id }) {
		panic("pool: worker " + w.id + " added twice")
	}
	ws := append(slices.Clip(old), w)
	p.workers.Store(&ws)
}

// Remove takes the worker with this ID out of the pool and returns it, or nil if absent.
func (p *Pool) Remove(id string) *Worker {
	p.mu.Lock()
	defer p.mu.Unlock()
	old := *p.workers.Load()
	i := slices.IndexFunc(old, func(x *Worker) bool { return x.id == id })
	if i < 0 {
		return nil
	}
	ws := slices.Delete(slices.Clone(old), i, i+1)
	p.workers.Store(&ws)
	return old[i]
}

// Live returns the number of live workers and the sum of their caps.
func (p *Pool) Live() (workers, slots int) {
	for _, w := range p.Workers() {
		w.mu.Lock()
		if w.live {
			workers++
			slots += w.cap
		}
		w.mu.Unlock()
	}
	return workers, slots
}
