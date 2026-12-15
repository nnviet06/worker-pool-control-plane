package limiter

import (
	"sync"
	"testing"
	"time"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

const ms = time.Millisecond

// feed observes n samples of rtt at now with queued requests waiting.
func feed(g *Gradient, now time.Time, n int, rtt time.Duration, queued int) {
	for range n {
		g.Observe(now, "x", rtt, queued)
	}
}

func TestBaselineIsTenthPercentileNotMinimum(t *testing.T) {
	g := NewGradient(GradientConfig{Floor: 1, Ceiling: 10})
	feed(g, t0, 1, 1*ms, 0)
	feed(g, t0, 29, 100*ms, 0)
	if base, n := g.baseline("x"); base != 100*ms || n != 30 {
		t.Fatalf("baseline = %v over %d, want 100ms over 30", base, n)
	}
	if got := g.Limit(); got != 10 {
		t.Fatalf("Limit() = %d after samples at the baseline, want 10", got)
	}
}

func TestBaselineSpansTwoBuckets(t *testing.T) {
	g := NewGradient(GradientConfig{Floor: 1, Ceiling: 10, Window: time.Minute})
	feed(g, t0, 20, 50*ms, 0)
	feed(g, t0.Add(time.Minute), 20, 100*ms, 0)
	if base, n := g.baseline("x"); base != 50*ms || n != 40 {
		t.Fatalf("baseline after one rotation = %v over %d, want 50ms over 40", base, n)
	}
	feed(g, t0.Add(2*time.Minute), 1, 100*ms, 0)
	if base, n := g.baseline("x"); base != 100*ms || n != 21 {
		t.Fatalf("baseline after two rotations = %v over %d, want 100ms over 21", base, n)
	}
	feed(g, t0.Add(5*time.Minute), 1, 200*ms, 0)
	if base, n := g.baseline("x"); base != 200*ms || n != 1 {
		t.Fatalf("baseline after a gap = %v over %d, want 200ms over 1", base, n)
	}
}

func TestBaselineIsPerClass(t *testing.T) {
	g := NewGradient(GradientConfig{Floor: 1, Ceiling: 10})
	feed(g, t0, 20, 100*ms, 0)
	for range 20 {
		g.Observe(t0, "slow", time.Second, 0)
	}
	if got := g.Limit(); got != 10 {
		t.Fatalf("Limit() = %d after a slow class at its own baseline, want 10", got)
	}
}

func TestSlowSampleNeedsMinSamples(t *testing.T) {
	g := NewGradient(GradientConfig{Floor: 1, Ceiling: 10, MinSamples: 20})
	feed(g, t0, 18, 100*ms, 0)
	feed(g, t0, 1, time.Second, 0)
	if got := g.Limit(); got != 10 {
		t.Fatalf("Limit() = %d with 19 samples, want 10", got)
	}
	feed(g, t0, 1, time.Second, 0)
	if got := g.Limit(); got != 9 {
		t.Fatalf("Limit() = %d with 20 samples, want 9", got)
	}
}

func TestToleranceAndGradientClamp(t *testing.T) {
	var changes []Change
	g := NewGradient(GradientConfig{Floor: 1, Ceiling: 10, OnChange: func(c Change) { changes = append(changes, c) }})
	feed(g, t0, 20, 100*ms, 0)
	feed(g, t0, 1, 149*ms, 0)
	if got := g.Limit(); got != 10 {
		t.Fatalf("Limit() = %d within tolerance, want 10", got)
	}
	// 10 + 0.2 × (10 × 0.5 − 10) = 9: a ratio of 0.1 is clamped to 0.5.
	feed(g, t0, 1, time.Second, 0)
	want := Change{From: 10, To: 9, Class: "x", RTT: time.Second, Baseline: 100 * ms, Gradient: 0.5}
	if len(changes) != 1 || changes[0] != want {
		t.Fatalf("changes = %+v, want [%+v]", changes, want)
	}
}

func TestHeadroomOnlyWhileRequestsWait(t *testing.T) {
	var changes []Change
	g := NewGradient(GradientConfig{Floor: 1, Ceiling: 10, OnChange: func(c Change) { changes = append(changes, c) }})
	feed(g, t0, 20, 100*ms, 0)
	feed(g, t0, 1, time.Second, 0)
	feed(g, t0, 10, 100*ms, 0)
	if got := g.Limit(); got != 9 {
		t.Fatalf("Limit() = %d with no queue, want 9", got)
	}
	feed(g, t0, 20, 100*ms, 8)
	if got := g.Limit(); got != 10 {
		t.Fatalf("Limit() = %d with a queue, want the ceiling 10", got)
	}
	if len(changes) != 2 || changes[1].From != 9 || changes[1].To != 10 {
		t.Fatalf("changes = %+v, want one down and one up", changes)
	}
}

func TestLimitStaysAboveFloor(t *testing.T) {
	g := NewGradient(GradientConfig{Floor: 2, Ceiling: 4})
	feed(g, t0, 20, 100*ms, 0)
	feed(g, t0, 100, time.Second, 0)
	if got := g.Limit(); got != 2 {
		t.Fatalf("Limit() = %d, want the floor 2", got)
	}
}

func TestNewGradientBounds(t *testing.T) {
	if got := NewGradient(GradientConfig{}).Limit(); got != 1 {
		t.Fatalf("Limit() with no bounds = %d, want 1", got)
	}
	if got := NewGradient(GradientConfig{Floor: 3, Ceiling: 2}).Limit(); got != 3 {
		t.Fatalf("Limit() with Ceiling below Floor = %d, want 3", got)
	}
}

func TestObserveAndLimitConcurrently(t *testing.T) {
	g := NewGradient(GradientConfig{Floor: 1, Ceiling: 8})
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Go(func() {
			for j := range 500 {
				g.Observe(t0.Add(time.Duration(j)*time.Second), "x", time.Duration(i+1)*100*ms, j%3)
				_ = g.Limit()
			}
		})
	}
	wg.Wait()
	if got := g.Limit(); got < 1 || got > 8 {
		t.Fatalf("Limit() = %d, want within [1, 8]", got)
	}
}

func TestSetBoundsMovesLimitWithCeiling(t *testing.T) {
	var changes []Change
	g := NewGradient(GradientConfig{Floor: 2, Ceiling: 4, OnChange: func(c Change) { changes = append(changes, c) }})
	feed(g, t0, 20, 100*ms, 0)
	feed(g, t0, 30, time.Second, 0) // slow down to the floor
	if got := g.Limit(); got != 2 {
		t.Fatalf("Limit() = %d, want the floor 2", got)
	}
	changes = nil
	g.SetBounds(3, 6) // one worker of cap 2 added
	if got := g.Limit(); got != 4 {
		t.Fatalf("Limit() after adding 2 slots = %d, want 4", got)
	}
	g.SetBounds(2, 4) // removed again
	if got := g.Limit(); got != 2 {
		t.Fatalf("Limit() after removing 2 slots = %d, want 2", got)
	}
	g.SetBounds(1, 2) // the floor no longer holds it up
	if got := g.Limit(); got != 1 {
		t.Fatalf("Limit() after removing 2 more slots = %d, want 1", got)
	}
	if len(changes) != 3 || changes[0].From != 2 || changes[0].To != 4 || changes[0].Class != "" {
		t.Fatalf("changes = %+v, want three with no class", changes)
	}
}

func TestSetBoundsClamps(t *testing.T) {
	g := NewGradient(GradientConfig{Floor: 2, Ceiling: 4})
	g.SetBounds(5, 6) // ceiling up by 2 from 4 gives 6
	if got := g.Limit(); got != 6 {
		t.Fatalf("Limit() = %d, want 6", got)
	}
	g.SetBounds(0, 0) // empty pool
	if got := g.Limit(); got != 1 {
		t.Fatalf("Limit() with an empty pool = %d, want 1", got)
	}
}
