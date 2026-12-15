// Package limiter holds the admission limit: how many requests may be in flight across the pool.
package limiter

import "time"

// Static is a fixed limit; wpcp sets it to the sum of the worker caps.
type Static struct {
	limit int
}

// NewStatic returns a limiter fixed at limit, raised to 1 if lower.
func NewStatic(limit int) *Static {
	return &Static{limit: max(limit, 1)}
}

// Limit returns the current limit.
func (s *Static) Limit() int { return s.limit }

// Observe ignores the sample; a static limit never changes.
func (s *Static) Observe(time.Time, string, time.Duration, int) {}

// Effective clamps limit to [live workers, sum of their caps], or returns 0 with no live worker.
func Effective(limit, liveWorkers, liveSlots int) int {
	if liveWorkers == 0 {
		return 0
	}
	return max(liveWorkers, min(limit, liveSlots))
}
