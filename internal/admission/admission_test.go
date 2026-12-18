package admission

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nnviet06/worker-pool-control-plane/internal/limiter"
	"github.com/nnviet06/worker-pool-control-plane/internal/picker"
	"github.com/nnviet06/worker-pool-control-plane/internal/pool"
	"github.com/nnviet06/worker-pool-control-plane/internal/queue"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// clock is a settable time source shared by a test and the controller.
type clock struct{ ns atomic.Int64 }

func newClock() *clock {
	c := &clock{}
	c.ns.Store(t0.UnixNano())
	return c
}

func (c *clock) now() time.Time          { return time.Unix(0, c.ns.Load()) }
func (c *clock) advance(d time.Duration) { c.ns.Add(int64(d)) }

func newController(clk *clock, queueCap int, workers ...*pool.Worker) *Controller {
	p := pool.New(workers...)
	_, slots := p.Live()
	return New(p, picker.New(p, picker.LeastInFlight{}), limiter.NewStatic(slots),
		queue.Config{Capacity: queueCap}, clk.now)
}

type outcome struct {
	w   *pool.Worker
	err error
}

// acquireAsync starts Acquire in a goroutine and waits until it is queued.
func acquireAsync(t *testing.T, ctx context.Context, c *Controller, deadline time.Time) <-chan outcome {
	t.Helper()
	before := c.Stats().Queued
	ch := make(chan outcome, 1)
	go func() {
		w, _, err := c.Acquire(ctx, "x", deadline)
		ch <- outcome{w, err}
	}()
	waitFor(t, func() bool { return c.Stats().Queued > before })
	return ch
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(2 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatal("condition not met within 2s")
}

func reason(err error) queue.Reason {
	var re *RejectError
	if errors.As(err, &re) {
		return re.Reason
	}
	return ""
}

func TestAcquireBelowLimitRunsAtOnce(t *testing.T) {
	c := newController(newClock(), 1, pool.NewWorker("a", 2))
	for range 2 {
		if _, _, err := c.Acquire(context.Background(), "x", t0.Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	if s := c.Stats(); s.InFlight != 2 || s.Queued != 0 {
		t.Fatalf("stats = %+v", s)
	}
}

func TestQueuedRequestsRunInOrderOnRelease(t *testing.T) {
	c := newController(newClock(), 2, pool.NewWorker("a", 1))
	first, _, _ := c.Acquire(context.Background(), "x", t0.Add(time.Minute))
	b := acquireAsync(t, context.Background(), c, t0.Add(time.Minute))
	cc := acquireAsync(t, context.Background(), c, t0.Add(time.Minute))

	c.Release(first, "x", 0, false)
	got := <-b
	if got.err != nil {
		t.Fatal(got.err)
	}
	select {
	case <-cc:
		t.Fatal("second queued request ran before the first released")
	default:
	}
	c.Release(got.w, "x", 0, false)
	if got := <-cc; got.err != nil {
		t.Fatal(got.err)
	}
}

func TestAcquireFrontWaitsAheadAndIgnoresCapacity(t *testing.T) {
	c := newController(newClock(), 1, pool.NewWorker("a", 1))
	held, _, _ := c.Acquire(context.Background(), "x", t0.Add(time.Minute))
	back := acquireAsync(t, context.Background(), c, t0.Add(time.Minute))

	front := make(chan outcome, 1)
	go func() {
		w, _, err := c.AcquireFront(context.Background(), "x", t0.Add(time.Minute), nil)
		front <- outcome{w, err}
	}()
	waitFor(t, func() bool { return c.Stats().Queued == 2 })

	c.Release(held, "x", 0, false)
	got := <-front
	if got.err != nil {
		t.Fatal(got.err)
	}
	select {
	case <-back:
		t.Fatal("request queued earlier ran before the failover")
	default:
	}
	c.Release(got.w, "x", 0, false)
	<-back
}

func TestAcquireFrontWaitsForAnotherWorker(t *testing.T) {
	a, b := pool.NewWorker("a", 1), pool.NewWorker("b", 1)
	c := newController(newClock(), 1, a, b)
	held, _, _ := c.Acquire(context.Background(), "x", t0.Add(time.Minute))
	failed := a
	if held == a {
		failed = b
	}

	got := make(chan outcome, 1)
	go func() {
		w, _, err := c.AcquireFront(context.Background(), "x", t0.Add(time.Minute), failed)
		got <- outcome{w, err}
	}()
	waitFor(t, func() bool { return c.Stats().Queued == 1 })

	c.Release(held, "x", 0, false)
	if r := <-got; r.err != nil || r.w != held {
		t.Fatalf("got worker %v, err %v; want the other worker %s", r.w, r.err, held.ID())
	}
}

func TestRejectWhenQueueFull(t *testing.T) {
	c := newController(newClock(), 1, pool.NewWorker("a", 1))
	c.Acquire(context.Background(), "x", t0.Add(time.Minute))
	acquireAsync(t, context.Background(), c, t0.Add(time.Minute))
	_, _, err := c.Acquire(context.Background(), "x", t0.Add(time.Minute))
	if reason(err) != queue.ReasonQueueFull {
		t.Fatalf("err = %v, want queue_full", err)
	}
}

func TestRejectWhenNoWorkerLive(t *testing.T) {
	w := pool.NewWorker("a", 1)
	w.SetLive(false)
	_, _, err := newController(newClock(), 1, w).Acquire(context.Background(), "x", t0.Add(time.Minute))
	if reason(err) != queue.ReasonNoWorker {
		t.Fatalf("err = %v, want no_worker", err)
	}
}

func TestDeadPoolDropsQueue(t *testing.T) {
	a := pool.NewWorker("a", 1)
	c := newController(newClock(), 1, a)
	held, _, _ := c.Acquire(context.Background(), "x", t0.Add(time.Minute))
	queued := acquireAsync(t, context.Background(), c, t0.Add(time.Minute))

	a.SetLive(false)
	c.Release(held, "x", 0, false)
	if got := <-queued; reason(got.err) != queue.ReasonNoWorker {
		t.Fatalf("err = %v, want no_worker", got.err)
	}
}

func TestExpiredRequestIsDropped(t *testing.T) {
	clk := newClock()
	c := newController(clk, 1, pool.NewWorker("a", 1))
	held, _, _ := c.Acquire(context.Background(), "x", t0.Add(time.Minute))
	queued := acquireAsync(t, context.Background(), c, t0.Add(time.Second))

	clk.advance(2 * time.Second)
	c.Release(held, "x", 0, false)
	if got := <-queued; reason(got.err) != queue.ReasonDeadline {
		t.Fatalf("err = %v, want deadline", got.err)
	}
	if s := c.Stats(); s.InFlight != 0 {
		t.Fatalf("in flight = %d after drop", s.InFlight)
	}
}

func TestCancelledWaiterLeavesNoSlotBehind(t *testing.T) {
	c := newController(newClock(), 1, pool.NewWorker("a", 1))
	held, _, _ := c.Acquire(context.Background(), "x", t0.Add(time.Minute))
	ctx, cancel := context.WithCancel(context.Background())
	queued := acquireAsync(t, ctx, c, t0.Add(time.Minute))

	cancel()
	if got := <-queued; !errors.Is(got.err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", got.err)
	}
	c.Release(held, "x", 0, false)
	if s := c.Stats(); s.InFlight != 0 || s.Queued != 0 {
		t.Fatalf("stats = %+v after cancel and release", s)
	}
}

// failoverAsync starts AcquireFront avoiding failed and waits until it is queued.
func failoverAsync(t *testing.T, c *Controller, failed *pool.Worker) <-chan outcome {
	t.Helper()
	before := c.Stats().Queued
	ch := make(chan outcome, 1)
	go func() {
		w, _, err := c.AcquireFront(context.Background(), "x", t0.Add(time.Minute), failed)
		ch <- outcome{w, err}
	}()
	waitFor(t, func() bool { return c.Stats().Queued > before })
	return ch
}

func receive(t *testing.T, ch <-chan outcome) outcome {
	t.Helper()
	select {
	case got := <-ch:
		return got
	case <-time.After(2 * time.Second):
		t.Fatal("no outcome within 2s")
		return outcome{}
	}
}

// holdBoth fills two cap-1 workers and returns the requests held on a and on b.
func holdBoth(t *testing.T, c *Controller, a *pool.Worker) (onA, onB *pool.Worker) {
	t.Helper()
	w1, _, _ := c.Acquire(context.Background(), "x", t0.Add(time.Minute))
	w2, _, _ := c.Acquire(context.Background(), "x", t0.Add(time.Minute))
	if w1 == a {
		return w1, w2
	}
	return w2, w1
}

func TestFailoverStuckAtHeadLetsOthersPass(t *testing.T) {
	a, b := pool.NewWorker("a", 1), pool.NewWorker("b", 1)
	c := newController(newClock(), 2, a, b)
	onA, onB := holdBoth(t, c, a)
	failover := failoverAsync(t, c, a)
	behind := acquireAsync(t, context.Background(), c, t0.Add(time.Minute))

	c.Release(onA, "x", 0, false)
	if got := receive(t, behind); got.err != nil || got.w != a {
		t.Fatalf("request behind the failover got %v, %v; want worker a", got.w, got.err)
	}
	if q := c.Stats().Queued; q != 1 {
		t.Fatalf("queued = %d, want the failover still waiting", q)
	}
	c.Release(onB, "x", 0, false)
	if got := receive(t, failover); got.err != nil || got.w != b {
		t.Fatalf("failover got %v, %v; want worker b", got.w, got.err)
	}
}

func TestArrivalBehindStuckFailoverRunsAtOnce(t *testing.T) {
	a, b := pool.NewWorker("a", 1), pool.NewWorker("b", 1)
	c := newController(newClock(), 2, a, b)
	onA, _ := holdBoth(t, c, a)
	failoverAsync(t, c, a)
	c.Release(onA, "x", 0, false)

	arrival := make(chan outcome, 1)
	go func() {
		w, _, err := c.Acquire(context.Background(), "x", t0.Add(time.Minute))
		arrival <- outcome{w, err}
	}()
	if got := receive(t, arrival); got.err != nil || got.w != a {
		t.Fatalf("arrival got %v, %v; want the free worker a", got.w, got.err)
	}
}

func TestCancelledWaiterFreesItsQueuePlace(t *testing.T) {
	c := newController(newClock(), 1, pool.NewWorker("a", 1))
	c.Acquire(context.Background(), "x", t0.Add(time.Minute))
	ctx, cancel := context.WithCancel(context.Background())
	queued := acquireAsync(t, ctx, c, t0.Add(time.Minute))

	cancel()
	<-queued
	if q := c.Stats().Queued; q != 0 {
		t.Fatalf("queued = %d after the client left", q)
	}
	if _, _, err := c.Acquire(ctx, "x", t0.Add(time.Minute)); reason(err) == queue.ReasonQueueFull {
		t.Fatal("rejected as queue_full by a place the gone client still held")
	}
}

func TestConcurrentAcquireNeverExceedsLimit(t *testing.T) {
	c := newController(newClock(), 1000, pool.NewWorker("a", 2), pool.NewWorker("b", 2))
	var running, peak atomic.Int32
	var wg sync.WaitGroup
	for range 200 {
		wg.Go(func() {
			w, _, err := c.Acquire(context.Background(), "x", t0.Add(time.Minute))
			if err != nil {
				t.Error(err)
				return
			}
			n := running.Add(1)
			for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
			}
			running.Add(-1)
			c.Release(w, "x", 0, false)
		})
	}
	wg.Wait()
	if peak.Load() > 4 {
		t.Fatalf("peak concurrency %d above limit 4", peak.Load())
	}
	if s := c.Stats(); s.InFlight != 0 || s.Queued != 0 {
		t.Fatalf("stats = %+v after all releases", s)
	}
}

// recordingLimiter is a fixed limit that records what Release feeds it.
type recordingLimiter struct {
	limit int
	mu    sync.Mutex
	seen  []observation
}

type observation struct {
	class  string
	rtt    time.Duration
	queued int
}

func (l *recordingLimiter) Limit() int { return l.limit }

func (l *recordingLimiter) Observe(_ time.Time, class string, rtt time.Duration, queued int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.seen = append(l.seen, observation{class, rtt, queued})
}

func TestReleaseObservesAnsweredRequestsOnly(t *testing.T) {
	clk := newClock()
	lim := &recordingLimiter{limit: 1}
	p := pool.New(pool.NewWorker("a", 1))
	c := New(p, picker.New(p, picker.LeastInFlight{}), lim, queue.Config{Capacity: 4}, clk.now)

	held, _, err := c.Acquire(context.Background(), "x", t0.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	next := acquireAsync(t, context.Background(), c, t0.Add(time.Minute))
	c.Release(held, "x", 5*time.Millisecond, true)
	got := <-next
	if got.err != nil {
		t.Fatal(got.err)
	}
	c.Release(got.w, "x", time.Millisecond, false)

	want := []observation{{"x", 5 * time.Millisecond, 1}}
	lim.mu.Lock()
	defer lim.mu.Unlock()
	if len(lim.seen) != len(want) || lim.seen[0] != want[0] {
		t.Fatalf("observed %+v, want %+v", lim.seen, want)
	}
}

func TestRemoveBusyWorkerFreesTheLimit(t *testing.T) {
	a, b := pool.NewWorker("a", 3), pool.NewWorker("b", 2)
	c := newController(newClock(), 8, a, b)
	b.SetLive(false)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var onA []*pool.Worker
	for range 3 {
		w, _, err := c.Acquire(ctx, "x", t0.Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		onA = append(onA, w)
	}
	c.Release(onA[2], "x", 0, false) // released before Remove: counted as usual
	b.SetLive(true)

	if got := c.Remove("a"); got != a {
		t.Fatalf("Remove(a) = %v", got)
	}
	if s := c.Stats(); s.InFlight != 0 {
		t.Fatalf("in flight after removing a = %d, want 0: draining requests still hold the limit", s.InFlight)
	}
	// b runs two at once although a still drains two.
	short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	defer stop()
	var onB []*pool.Worker
	for range 2 {
		w, _, err := c.Acquire(short, "x", t0.Add(time.Minute))
		if err != nil || w != b {
			t.Fatalf("Acquire while a drains = %v, %v; want b", w, err)
		}
		onB = append(onB, w)
	}

	for _, w := range onA[:2] {
		c.Release(w, "x", 0, false) // released after Remove: already out of the limit
	}
	if s := c.Stats(); s.InFlight != 2 {
		t.Fatalf("in flight after a drained = %d, want b's 2", s.InFlight)
	}
	select {
	case <-a.Idle():
	default:
		t.Fatal("a not idle after its last release")
	}
	for _, w := range onB {
		c.Release(w, "x", 0, false)
	}
	if s := c.Stats(); s.InFlight != 0 {
		t.Fatalf("in flight after all releases = %d", s.InFlight)
	}
	if c.Remove("a") != nil {
		t.Fatal("second Remove(a) found a worker")
	}
}

func TestRemoveDispatchesQueuedRequests(t *testing.T) {
	a, b := pool.NewWorker("a", 2), pool.NewWorker("b", 1)
	c := newController(newClock(), 8, a, b)
	b.SetLive(false)
	var held []*pool.Worker
	for range 2 {
		w, _, err := c.Acquire(context.Background(), "x", t0.Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, w)
	}
	b.SetLive(true)
	c.limiter.(*limiter.Static).SetLimit(2) // a's two requests fill the limit, so the next one queues
	ch := acquireAsync(t, context.Background(), c, t0.Add(time.Minute))
	c.Remove("a")
	select {
	case got := <-ch:
		if got.err != nil || got.w != b {
			t.Fatalf("queued request got %v, %v; want b", got.w, got.err)
		}
		c.Release(got.w, "x", 0, false)
	case <-time.After(2 * time.Second):
		t.Fatal("queued request not dispatched when a left the limit")
	}
	for _, w := range held {
		c.Release(w, "x", 0, false)
	}
}

func TestAddRemoveUnderLoad(t *testing.T) {
	base := pool.NewWorker("base", 2)
	p := pool.New(base)
	c := New(p, picker.New(p, picker.LeastInFlight{}), limiter.NewStatic(64), queue.Config{Capacity: 64}, time.Now)
	var removed []*pool.Worker
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for range 200 {
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
				w, _, err := c.Acquire(ctx, "x", time.Now().Add(time.Minute))
				cancel()
				if err == nil {
					c.Release(w, "x", 0, false)
				}
			}
		})
	}
	wg.Go(func() {
		for i := range 200 {
			id := "w" + strconv.Itoa(i)
			w := pool.NewPendingWorker(id, 2)
			p.Add(w)
			w.SetLive(true)
			removed = append(removed, c.Remove(id))
		}
	})
	wg.Wait()

	if s := c.Stats(); s.InFlight != 0 || s.Queued != 0 {
		t.Fatalf("stats after load = %+v, want nothing in flight or queued", s)
	}
	if s := base.Snapshot(); s.InFlight != 0 {
		t.Fatalf("base holds %d slots after load", s.InFlight)
	}
	for _, w := range removed {
		select {
		case <-w.Idle():
		default:
			t.Fatalf("removed worker %s still holds a slot", w.ID())
		}
	}
}
