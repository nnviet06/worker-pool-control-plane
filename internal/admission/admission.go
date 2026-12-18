// Package admission decides whether each request runs now, waits in the queue or is rejected.
// One mutex covers admission, placement and dispatch; it is never held across a call to a worker.
package admission

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nnviet06/worker-pool-control-plane/internal/limiter"
	"github.com/nnviet06/worker-pool-control-plane/internal/picker"
	"github.com/nnviet06/worker-pool-control-plane/internal/pool"
	"github.com/nnviet06/worker-pool-control-plane/internal/queue"
)

// Limiter reports the current admission limit and learns from completed requests.
type Limiter interface {
	Limit() int
	Observe(now time.Time, class string, rtt time.Duration, queued int)
}

// RejectError is returned when a request is not served; Reason goes to the client in X-Wpcp-Reason.
type RejectError struct {
	Reason queue.Reason
}

func (e *RejectError) Error() string { return "admission: rejected: " + string(e.Reason) }

// Stats is a snapshot of the controller for /debug/state.
type Stats struct {
	Limit     int `json:"limit"`
	Effective int `json:"effective_limit"`
	InFlight  int `json:"in_flight"`
	Queued    int `json:"queued"`
}

// Controller admits requests onto a pool.
type Controller struct {
	pool    *pool.Pool
	picker  *picker.Picker
	limiter Limiter
	now     func() time.Time

	mu       sync.Mutex
	queue    *queue.Queue[*waiter]
	inFlight int
}

// New returns a controller. now is the clock; pass time.Now outside tests.
func New(p *pool.Pool, pk *picker.Picker, l Limiter, qc queue.Config, now func() time.Time) *Controller {
	return &Controller{pool: p, picker: pk, limiter: l, now: now, queue: queue.New[*waiter](qc)}
}

// Acquire reserves a slot for class c, to be Released, queueing at the limit; or a *RejectError.
func (c *Controller) Acquire(ctx context.Context, class pool.Class, deadline time.Time) (*pool.Worker, picker.Choice, error) {
	return c.acquire(ctx, class, deadline, false, nil)
}

// AcquireFront is Acquire for a failover: never on failed, at the queue head, never queue_full.
func (c *Controller) AcquireFront(ctx context.Context, class pool.Class, deadline time.Time, failed *pool.Worker) (*pool.Worker, picker.Choice, error) {
	return c.acquire(ctx, class, deadline, true, failed)
}

func (c *Controller) acquire(ctx context.Context, class pool.Class, deadline time.Time, front bool, avoid *pool.Worker) (*pool.Worker, picker.Choice, error) {
	now := c.now()
	c.mu.Lock()
	// Dispatch first, so an arrival never passes a queued request that could already run.
	c.dispatchLocked()
	live, slots := c.pool.Live()
	if live == 0 {
		c.mu.Unlock()
		return nil, picker.Choice{}, &RejectError{queue.ReasonNoWorker}
	}
	admitted := c.queue.Len() == 0 && c.inFlight < limiter.Effective(c.limiter.Limit(), live, slots)
	if admitted {
		w, ch, err := c.picker.PickAvoiding(class, avoid)
		if err == nil {
			c.inFlight++
			c.mu.Unlock()
			return w, ch, nil
		}
		if errors.Is(err, picker.ErrNoWorker) {
			c.mu.Unlock()
			return nil, picker.Choice{}, &RejectError{queue.ReasonNoWorker}
		}
	}
	wt := &waiter{class: class, avoid: avoid, enqueued: now, deadline: deadline, ready: make(chan result, 1)}
	if admitted || front {
		// Placement lost a race after admission, or this is a failover: both wait at the head.
		c.queue.PushFront(wt, now, deadline)
	} else if !c.queue.Push(wt, now, deadline) {
		c.mu.Unlock()
		return nil, picker.Choice{}, &RejectError{queue.ReasonQueueFull}
	}
	// A free slot may be usable by this request even though the queue was not empty.
	c.dispatchLocked()
	c.mu.Unlock()

	select {
	case r := <-wt.ready:
		return r.w, r.choice, r.err
	case <-ctx.Done():
		if wt.cancel() {
			// Free the place at once, so a request whose client left never counts as queued.
			c.mu.Lock()
			c.queue.RemoveFunc(func(x *waiter) bool { return x == wt })
			c.mu.Unlock()
		} else if r := <-wt.ready; r.w != nil {
			// Dispatch decided first; give back the slot it got.
			c.Release(r.w, class, 0, false)
		}
		return nil, picker.Choice{}, ctx.Err()
	}
}

// Release frees a slot and dispatches the next queued request; with ok, rtt goes to the limiter.
func (c *Controller) Release(w *pool.Worker, class pool.Class, rtt time.Duration, ok bool) {
	retired := w.Release(class)
	c.mu.Lock()
	defer c.mu.Unlock()
	if !retired {
		c.inFlight-- // a retired worker's slots left inFlight in Remove
	}
	if ok {
		c.limiter.Observe(c.now(), string(class), rtt, c.queue.Len())
	}
	c.dispatchLocked()
}

// Remove drops worker id from the pool and lets its requests drain outside the limit; nil if absent.
func (c *Controller) Remove(id string) *pool.Worker {
	c.mu.Lock()
	defer c.mu.Unlock()
	w := c.pool.Remove(id)
	if w == nil {
		return nil
	}
	// Every slot is reserved under c.mu, so Retire counts exactly the slots inFlight holds for w.
	c.inFlight -= w.Retire()
	c.dispatchLocked()
	return w
}

// Run sweeps and dispatches every interval until ctx ends; this also picks up re-admitted workers.
func (c *Controller) Run(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.mu.Lock()
			c.dispatchLocked()
			c.mu.Unlock()
		}
	}
}

// InFlight returns the number of requests holding a worker slot.
func (c *Controller) InFlight() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.inFlight
}

// Stats returns a snapshot of the controller.
func (c *Controller) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	live, slots := c.pool.Live()
	limit := c.limiter.Limit()
	return Stats{
		Limit:     limit,
		Effective: limiter.Effective(limit, live, slots),
		InFlight:  c.inFlight,
		Queued:    c.queue.Len(),
	}
}

// dispatchLocked sweeps the queue, then fills free slots in queue order. c.mu must be held.
func (c *Controller) dispatchLocked() {
	live, slots := c.pool.Live()
	if live == 0 {
		for _, wt := range c.queue.DropAll() {
			wt.finish(result{err: &RejectError{queue.ReasonNoWorker}})
		}
		return
	}
	for _, d := range c.queue.Sweep(c.now()) {
		d.Value.finish(result{err: &RejectError{d.Reason}})
	}
	var skipped []*waiter
	for c.inFlight < limiter.Effective(c.limiter.Limit(), live, slots) {
		wt, ok := c.queue.Pop()
		if !ok {
			break
		}
		if wt.cancelled() {
			continue
		}
		w, ch, err := c.picker.PickAvoiding(wt.class, wt.avoid)
		if err != nil {
			if wt.avoid != nil && errors.Is(err, picker.ErrNoSlot) {
				// A failover whose only free slot is on the worker it failed on lets the rest pass.
				skipped = append(skipped, wt)
				continue
			}
			// State changed since Live; try again next tick.
			c.queue.PushFront(wt, wt.enqueued, wt.deadline)
			break
		}
		if wt.finish(result{w: w, choice: ch}) {
			c.inFlight++
		} else {
			w.Release(wt.class)
		}
	}
	for _, wt := range slices.Backward(skipped) {
		c.queue.PushFront(wt, wt.enqueued, wt.deadline)
	}
}

type result struct {
	w      *pool.Worker
	choice picker.Choice
	err    error
}

const (
	waiting int32 = iota
	finished
	cancelled
)

// waiter is a queued request. Exactly one of finish and cancel wins.
type waiter struct {
	class    pool.Class
	avoid    *pool.Worker // set on a failover: the worker it failed on
	enqueued time.Time
	deadline time.Time
	ready    chan result // buffered, so finish never blocks under c.mu
	state    atomic.Int32
}

func (w *waiter) finish(r result) bool {
	if !w.state.CompareAndSwap(waiting, finished) {
		return false
	}
	w.ready <- r
	return true
}

func (w *waiter) cancel() bool { return w.state.CompareAndSwap(waiting, cancelled) }

func (w *waiter) cancelled() bool { return w.state.Load() == cancelled }
