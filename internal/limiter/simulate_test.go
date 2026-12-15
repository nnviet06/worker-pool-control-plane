// The simulation runs a limiter against a synthetic pool on a fake clock, one event at a time.
// Arrivals are Poisson from a fixed seed, and the proxy queue is FIFO with room for simQueue.
// A request is simS seconds of work, its speed recomputed at each event from its worker's load.

package limiter

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

const (
	simS      = 0.1 // seconds a request takes alone
	simWindow = 10 * time.Second
	simQueue  = 16
)

type limiterUnderTest interface {
	Limit() int
	Observe(now time.Time, class string, rtt time.Duration, queued int)
}

// simPool is workers with a slot count each and a speed for a request sharing its worker with n-1.
type simPool struct {
	workers  int
	slots    int // per worker, as the proxy sees it
	speed    func(n int) float64
	capacity float64 // requests per second the pool completes at best
}

type simResult struct {
	limitTime map[int]float64 // seconds spent at each limit in the second half of the overload
	done      int             // completions in the second half
	fewest    int             // fewest completions in one window
	changes   int             // changes of the limit in the second half
}

type simJob struct {
	left, start float64
}

// simulate runs two windows at half capacity, then twenty at three times capacity.
func simulate(lim limiterUnderTest, p simPool) simResult {
	rng := rand.New(rand.NewPCG(1, 2))
	warmEnd := 2 * simWindow.Seconds()
	end := warmEnd + 20*simWindow.Seconds()
	half := warmEnd + (end-warmEnd)/2
	rate := func(t float64) float64 {
		if t < warmEnd {
			return 0.5 * p.capacity
		}
		return 3 * p.capacity
	}

	res := simResult{limitTime: map[int]float64{}, fewest: math.MaxInt}
	perWindow := make([]int, int(end/simWindow.Seconds()))
	workers := make([][]*simJob, p.workers)
	var queue []float64 // arrival times
	inFlight, last := 0, lim.Limit()
	t, next := 0.0, rng.ExpFloat64()/rate(0)

	for t < end {
		dt := math.Inf(1)
		for _, jobs := range workers {
			for _, j := range jobs {
				dt = min(dt, j.left/p.speed(len(jobs)))
			}
		}
		arrival := next-t <= dt
		if arrival {
			dt = next - t
		}
		if t >= half {
			res.limitTime[lim.Limit()] += min(dt, end-t)
		}
		for _, jobs := range workers {
			s := p.speed(len(jobs))
			for _, j := range jobs {
				j.left -= dt * s
			}
		}
		t += dt

		if arrival {
			if len(queue) < simQueue {
				queue = append(queue, t)
			}
			next = t + rng.ExpFloat64()/rate(t)
		} else {
			for w, jobs := range workers {
				workers[w] = slices.DeleteFunc(jobs, func(j *simJob) bool {
					if j.left > 1e-12 {
						return false
					}
					inFlight--
					rtt := time.Duration((t - j.start) * float64(time.Second))
					lim.Observe(t0.Add(time.Duration(t*float64(time.Second))), "x", rtt, len(queue))
					if t < end {
						perWindow[int(t/simWindow.Seconds())]++
					}
					if t >= half {
						res.done++
					}
					return true
				})
			}
		}

		for len(queue) > 0 && inFlight < Effective(lim.Limit(), p.workers, p.workers*p.slots) {
			w := 0
			for i := range workers {
				if len(workers[i]) < len(workers[w]) {
					w = i
				}
			}
			if len(workers[w]) >= p.slots {
				break
			}
			workers[w] = append(workers[w], &simJob{left: simS, start: t})
			queue = queue[1:]
			inFlight++
		}
		if l := lim.Limit(); l != last {
			if t >= half {
				res.changes++
			}
			last = l
		}
	}
	for _, n := range perWindow {
		res.fewest = min(res.fewest, n)
	}
	return res
}

// settled reports whether the limits seen span at most two adjacent values.
func settled(limits []int) bool {
	return len(limits) > 0 && slices.Max(limits)-slices.Min(limits) <= 1
}

func (r simResult) limits() []int {
	var ls []int
	for l, s := range r.limitTime {
		if s > 0 {
			ls = append(ls, l)
		}
	}
	slices.Sort(ls)
	return ls
}

func newSimGradient(floor, ceiling int) *Gradient {
	return NewGradient(GradientConfig{Floor: floor, Ceiling: ceiling, Window: simWindow})
}

func TestSettledCatchesOscillation(t *testing.T) {
	if settled([]int{2, 8, 2, 8}) {
		t.Error("settled(2, 8, 2, 8) = true, want false")
	}
	if !settled([]int{3, 4, 3, 4}) {
		t.Error("settled(3, 4, 3, 4) = false, want true")
	}
}

// TestSimulationThrashingWorkerSettles runs one worker that thrashes beyond 3 behind a limit of 8.
func TestSimulationThrashingWorkerSettles(t *testing.T) {
	const c = 3.0
	thrash := simPool{workers: 1, slots: 8, capacity: c / simS, speed: func(n int) float64 {
		if float64(n) <= c {
			return 1
		}
		return (c / float64(n)) * (c / float64(n))
	}}
	g := simulate(newSimGradient(1, 8), thrash)
	s := simulate(NewStatic(8), thrash)
	t.Logf("gradient: limits %v, time %v, %d changes, %d done; static 8: %d done; fewest per window %d",
		g.limits(), g.limitTime, g.changes, g.done, s.done, g.fewest)

	if got := g.limits(); !slices.Equal(got, []int{3, 4}) {
		t.Errorf("limits = %v, want [3 4]", got)
	}
	if float64(g.done) < 1.5*float64(s.done) {
		t.Errorf("done = %d, want at least 1.5 × static %d", g.done, s.done)
	}
	if g.fewest < 20 {
		t.Errorf("fewest samples in a window = %d, want at least MinSamples 20", g.fewest)
	}
}

// TestSimulationHardCapPoolSettles runs two workers of cap 2 where sharing costs k times alone.
func TestSimulationHardCapPoolSettles(t *testing.T) {
	for _, k := range []float64{2.0, 2.85} {
		pair := simPool{workers: 2, slots: 2, capacity: 4 / (k * simS), speed: func(n int) float64 {
			if n <= 1 {
				return 1
			}
			return 1 / k
		}}
		r := simulate(newSimGradient(2, 4), pair)
		t.Logf("k %.2f: limits %v, time %v, %d changes, %d done; fewest per window %d",
			k, r.limits(), r.limitTime, r.changes, r.done, r.fewest)

		if !settled(r.limits()) {
			t.Errorf("k %.2f: limits = %v, want two adjacent values at most", k, r.limits())
		}
		if r.limitTime[2]+r.limitTime[3] == 0 {
			t.Errorf("k %.2f: limit stayed at the ceiling, time %v", k, r.limitTime)
		}
		if r.fewest < 20 {
			t.Errorf("k %.2f: fewest samples in a window = %d, want at least MinSamples 20", k, r.fewest)
		}
	}
}
