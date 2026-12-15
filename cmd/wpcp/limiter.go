package main

import (
	"fmt"
	"log"
	"time"

	"github.com/nnviet06/worker-pool-control-plane/internal/admission"
	"github.com/nnviet06/worker-pool-control-plane/internal/limiter"
)

// newLimiter builds the limiter named by -limiter, bounded by the worker count and the sum of caps.
func newLimiter(name string, workers, cap int, tolerance float64, window time.Duration) (admission.Limiter, error) {
	switch name {
	case "static":
		return limiter.NewStatic(workers * cap), nil
	case "gradient":
		if tolerance < 1 {
			return nil, fmt.Errorf("-limit-tolerance must be at least 1, got %g", tolerance)
		}
		if window <= 0 {
			return nil, fmt.Errorf("-limit-window must be positive, got %v", window)
		}
		return limiter.NewGradient(limiter.GradientConfig{
			Floor:     workers,
			Ceiling:   workers * cap,
			Tolerance: tolerance,
			Window:    window,
			OnChange:  logLimitChange,
		}), nil
	}
	return nil, fmt.Errorf("-limiter %q, want static or gradient", name)
}

// logLimitChange writes one line per change of the gradient limit.
func logLimitChange(c limiter.Change) {
	if c.Class == "" {
		log.Printf("wpcp: limit %d -> %d, worker set changed", c.From, c.To)
		return
	}
	log.Printf("wpcp: limit %d -> %d, gradient %.2f, %s rtt %v baseline %v",
		c.From, c.To, c.Gradient, c.Class, c.RTT.Round(time.Millisecond), c.Baseline.Round(time.Millisecond))
}
