package limiter

import (
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// GradientConfig sets a Gradient; out-of-range fields other than Floor and Ceiling take defaults.
type GradientConfig struct {
	Floor, Ceiling int           // configured bounds: the worker count and the sum of caps
	Tolerance      float64       // an rtt below Tolerance × baseline reads as no slowdown
	Smoothing      float64       // weight of each new estimate in the limit
	HeadroomMax    int           // most one sample adds to the estimate while requests wait
	Window         time.Duration // one baseline bucket; the baseline spans one to two buckets
	MinSamples     int           // samples a class needs before its baseline is used
	OnChange       func(Change)  // called when the whole-number limit changes
}

// Change describes a change of the whole-number limit and the sample that caused it.
// A change made by SetBounds has no sample: Class is empty.
type Change struct {
	From, To      int
	Class         string
	RTT, Baseline time.Duration
	Gradient      float64
}

// Gradient is a limit that falls while requests run slow for their class and rises while some wait.
type Gradient struct {
	cfg   GradientConfig
	whole atomic.Int64

	mu        sync.Mutex
	limit     float64
	start     time.Time
	cur, prev map[string][]time.Duration // sorted rtts per class
}

// NewGradient returns a limiter at its ceiling; Floor is raised to 1 and Ceiling to Floor.
func NewGradient(cfg GradientConfig) *Gradient {
	cfg.Floor = max(cfg.Floor, 1)
	cfg.Ceiling = max(cfg.Ceiling, cfg.Floor)
	if cfg.Tolerance < 1 {
		cfg.Tolerance = 1.5
	}
	if cfg.Smoothing <= 0 || cfg.Smoothing > 1 {
		cfg.Smoothing = 0.2
	}
	if cfg.HeadroomMax <= 0 {
		cfg.HeadroomMax = 1
	}
	if cfg.Window <= 0 {
		cfg.Window = 2 * time.Minute
	}
	if cfg.MinSamples <= 0 {
		cfg.MinSamples = 20
	}
	g := &Gradient{cfg: cfg, limit: float64(cfg.Ceiling), cur: map[string][]time.Duration{}, prev: map[string][]time.Duration{}}
	g.whole.Store(int64(cfg.Ceiling))
	return g
}

// Limit returns the current limit.
func (g *Gradient) Limit() int { return int(g.whole.Load()) }

// Observe moves the limit after a request of class completed in rtt with queued requests waiting.
func (g *Gradient) Observe(now time.Time, class string, rtt time.Duration, queued int) {
	g.mu.Lock()
	g.rotate(now)
	i, _ := slices.BinarySearch(g.cur[class], rtt)
	g.cur[class] = slices.Insert(g.cur[class], i, rtt)
	base, n := g.baseline(class)

	grad := 1.0
	if n >= g.cfg.MinSamples && float64(rtt) >= g.cfg.Tolerance*float64(base) {
		grad = min(1, max(0.5, float64(base)/float64(rtt)))
	}
	estimate := g.limit*grad + float64(min(queued, g.cfg.HeadroomMax))
	g.limit += g.cfg.Smoothing * (estimate - g.limit)
	g.limit = min(float64(g.cfg.Ceiling), max(float64(g.cfg.Floor), g.limit))
	to := int(math.Floor(g.limit))
	from := int(g.whole.Swap(int64(to)))
	g.mu.Unlock()

	if to != from && g.cfg.OnChange != nil {
		g.cfg.OnChange(Change{From: from, To: to, Class: class, RTT: rtt, Baseline: base, Gradient: grad})
	}
}

// SetBounds moves the limit by the change of ceiling, then clamps it to the new bounds.
func (g *Gradient) SetBounds(floor, ceiling int) {
	floor = max(floor, 1)
	ceiling = max(ceiling, floor)
	g.mu.Lock()
	// A new worker's slots count at once instead of waiting for headroom to raise the limit.
	g.limit += float64(ceiling - g.cfg.Ceiling)
	g.cfg.Floor, g.cfg.Ceiling = floor, ceiling
	g.limit = min(float64(ceiling), max(float64(floor), g.limit))
	to := int(math.Floor(g.limit))
	from := int(g.whole.Swap(int64(to)))
	g.mu.Unlock()

	if to != from && g.cfg.OnChange != nil {
		g.cfg.OnChange(Change{From: from, To: to})
	}
}

// rotate starts a new bucket every Window, dropping the older one; g.mu must be held.
func (g *Gradient) rotate(now time.Time) {
	if g.start.IsZero() {
		g.start = now
	}
	d := now.Sub(g.start)
	if d < g.cfg.Window {
		return
	}
	g.prev, g.cur = g.cur, map[string][]time.Duration{}
	if d >= 2*g.cfg.Window {
		g.prev = map[string][]time.Duration{}
	}
	g.start = now
}

// baseline returns the 10th percentile rtt of class over both buckets and the sample count.
func (g *Gradient) baseline(class string) (time.Duration, int) {
	a, b := g.cur[class], g.prev[class]
	n := len(a) + len(b)
	if n == 0 {
		return 0, 0
	}
	// The minimum is not used: one unusually fast sample would read every later one as overload.
	k := (n - 1) / 10
	i, j := 0, 0
	for {
		if j >= len(b) || (i < len(a) && a[i] <= b[j]) {
			if i+j == k {
				return a[i], n
			}
			i++
		} else {
			if i+j == k {
				return b[j], n
			}
			j++
		}
	}
}
