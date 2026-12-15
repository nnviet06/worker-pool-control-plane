// Package limiter holds the admission limit: how many requests may be in flight across the pool.
package limiter

import (
	"sync/atomic"
	"time"
)

// Static is a limit set from outside; wpcp sets it to the sum of the worker caps.
type Static struct {
	limit atomic.Int64
}

// NewStatic returns a limiter at limit, raised to 1 if lower.
func NewStatic(limit int) *Static {
	s := &Static{}
	s.SetLimit(limit)
	return s
}

// Limit returns the current limit.
func (s *Static) Limit() int { return int(s.limit.Load()) }

// SetLimit replaces the limit, raised to 1 if lower.
func (s *Static) SetLimit(limit int) { s.limit.Store(int64(max(limit, 1))) }

// Observe ignores the sample; a static limit moves only by SetLimit.
func (s *Static) Observe(time.Time, string, time.Duration, int) {}

// Effective clamps limit to [live workers, sum of their caps], or returns 0 with no live worker.
func Effective(limit, liveWorkers, liveSlots int) int {
	if liveWorkers == 0 {
		return 0
	}
	return max(liveWorkers, min(limit, liveSlots))
}
