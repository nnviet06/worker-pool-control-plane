// Package queue is the bounded in-memory queue where admitted requests wait for a slot.
// It only decides what to drop; the caller decides when, by calling Sweep.
package queue

import (
	"slices"
	"sync"
	"time"
)

// Reason is why a request was not served, as sent to the client in X-Wpcp-Reason.
type Reason string

const (
	ReasonQueueFull      Reason = "queue_full"
	ReasonQueueWait      Reason = "queue_wait"
	ReasonDeadline       Reason = "deadline"
	ReasonNoWorker       Reason = "no_worker"
	ReasonFailoverBudget Reason = "failover_budget"
)

// Config sets the bound and the drop rules.
type Config struct {
	// Capacity is the number of entries Push accepts.
	Capacity int
	// MaxWait is how long an entry may wait. Zero disables the rule.
	MaxWait time.Duration
	// SendFloor is the smallest budget worth sending; an entry with less is dropped as deadline.
	SendFloor time.Duration
}

// Drop is an entry removed by a drop rule.
type Drop[T any] struct {
	Value  T
	Reason Reason
}

type entry[T any] struct {
	v        T
	enqueued time.Time
	deadline time.Time
}

// Queue is a FIFO of waiting requests, safe for concurrent use.
type Queue[T any] struct {
	cfg Config

	mu      sync.Mutex
	entries []entry[T]
}

// New returns an empty queue.
func New[T any](cfg Config) *Queue[T] {
	return &Queue[T]{cfg: cfg}
}

// Push adds v at the tail; it returns false (queue_full) when the queue holds Capacity entries.
func (q *Queue[T]) Push(v T, enqueued, deadline time.Time) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.entries) >= q.cfg.Capacity {
		return false
	}
	q.entries = append(q.entries, entry[T]{v, enqueued, deadline})
	return true
}

// PushFront adds v at the head and ignores Capacity; only already admitted requests use it.
// They are bounded by the admission limit, and rejecting them would drop work the proxy accepted.
func (q *Queue[T]) PushFront(v T, enqueued, deadline time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.entries = append([]entry[T]{{v, enqueued, deadline}}, q.entries...)
}

// Pop removes and returns the head. Call Sweep first so the head is not an entry to drop.
func (q *Queue[T]) Pop() (v T, ok bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.entries) == 0 {
		return v, false
	}
	v = q.entries[0].v
	var zero entry[T]
	q.entries[0] = zero
	q.entries = q.entries[1:]
	return v, true
}

// Sweep removes and returns, in queue order, entries under SendFloor at now or past MaxWait.
func (q *Queue[T]) Sweep(now time.Time) []Drop[T] {
	q.mu.Lock()
	defer q.mu.Unlock()
	var drops []Drop[T]
	kept := q.entries[:0]
	for _, e := range q.entries {
		switch {
		case e.deadline.Sub(now) < q.cfg.SendFloor:
			drops = append(drops, Drop[T]{e.v, ReasonDeadline})
		case q.cfg.MaxWait > 0 && now.Sub(e.enqueued) > q.cfg.MaxWait:
			drops = append(drops, Drop[T]{e.v, ReasonQueueWait})
		default:
			kept = append(kept, e)
		}
	}
	clear(q.entries[len(kept):])
	q.entries = kept
	return drops
}

// DropAll empties the queue and returns every entry in order, so a dead pool fails fast.
func (q *Queue[T]) DropAll() []T {
	q.mu.Lock()
	defer q.mu.Unlock()
	vs := make([]T, len(q.entries))
	for i, e := range q.entries {
		vs[i] = e.v
	}
	q.entries = nil
	return vs
}

// RemoveFunc removes the first entry for which match returns true and reports whether it found one.
func (q *Queue[T]) RemoveFunc(match func(T) bool) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	for i, e := range q.entries {
		if match(e.v) {
			q.entries = slices.Delete(q.entries, i, i+1)
			return true
		}
	}
	return false
}

// Len returns the number of waiting entries.
func (q *Queue[T]) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.entries)
}
