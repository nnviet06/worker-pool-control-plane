package pool

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestReserveUpToCap(t *testing.T) {
	w := NewWorker("a", 2)
	if !w.Reserve("x") || !w.Reserve("y") {
		t.Fatal("reserve below cap failed")
	}
	if w.Reserve("x") {
		t.Fatal("reserve above cap succeeded")
	}
	s := w.Snapshot()
	if s.InFlight != 2 || s.ByClass["x"] != 1 || s.ByClass["y"] != 1 {
		t.Fatalf("snapshot = %+v", s)
	}
}

func TestReserveOnDeadWorker(t *testing.T) {
	w := NewWorker("a", 2)
	w.SetLive(false)
	if w.Reserve("x") {
		t.Fatal("reserve on dead worker succeeded")
	}
}

func TestDownClosesWhenNotLive(t *testing.T) {
	w := NewWorker("a", 1)
	down := w.Down()
	w.SetLive(false)
	select {
	case <-down:
	default:
		t.Fatal("Down not closed after SetLive(false)")
	}
	w.SetLive(false) // a second call must not close twice
	w.SetLive(true)
	select {
	case <-w.Down():
		t.Fatal("Down closed after the worker came back")
	default:
	}
}

func TestReleaseFreesSlot(t *testing.T) {
	w := NewWorker("a", 1)
	w.Reserve("x")
	w.Release("x")
	if s := w.Snapshot(); s.InFlight != 0 || len(s.ByClass) != 0 {
		t.Fatalf("snapshot after release = %+v", s)
	}
	if !w.Reserve("x") {
		t.Fatal("reserve after release failed")
	}
}

func TestReleaseWithoutReservePanics(t *testing.T) {
	w := NewWorker("a", 1)
	defer func() {
		if recover() == nil {
			t.Fatal("release without reserve did not panic")
		}
	}()
	w.Release("x")
}

func TestSnapshotIsACopy(t *testing.T) {
	w := NewWorker("a", 2)
	w.Reserve("x")
	s := w.Snapshot()
	s.ByClass["x"] = 5
	if got := w.Snapshot().ByClass["x"]; got != 1 {
		t.Fatalf("worker state changed through snapshot: %d", got)
	}
}

func TestLiveCountsOnlyLiveWorkers(t *testing.T) {
	a, b, c := NewWorker("a", 2), NewWorker("b", 3), NewWorker("c", 4)
	b.SetLive(false)
	workers, slots := New(a, b, c).Live()
	if workers != 2 || slots != 6 {
		t.Fatalf("Live() = %d workers, %d slots; want 2, 6", workers, slots)
	}
}

func TestConcurrentReserveNeverExceedsCap(t *testing.T) {
	w := NewWorker("a", 2)
	var ok atomic.Int32
	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() {
			if w.Reserve("x") {
				ok.Add(1)
			}
		})
	}
	wg.Wait()
	if ok.Load() != 2 {
		t.Fatalf("reserved %d slots, cap is 2", ok.Load())
	}
}

func TestConcurrentReserveReleaseWithLivenessChanges(t *testing.T) {
	w := NewWorker("a", 2)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 1000 {
				if w.Reserve("x") {
					if s := w.Snapshot(); s.InFlight > s.Cap {
						t.Errorf("in flight %d above cap %d", s.InFlight, s.Cap)
					}
					w.Release("x")
				}
			}
		})
	}
	wg.Go(func() {
		for i := range 1000 {
			w.SetLive(i%2 == 0)
		}
	})
	wg.Wait()
	if s := w.Snapshot(); s.InFlight != 0 {
		t.Fatalf("in flight after all releases = %d", s.InFlight)
	}
}

func closed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func TestPendingWorkerTakesNoRequests(t *testing.T) {
	w := NewPendingWorker("a", 1)
	if w.Reserve("x") || !closed(w.Down()) {
		t.Fatal("pending worker is live")
	}
	w.SetLive(true)
	if !w.Reserve("x") {
		t.Fatal("reserve failed after the worker went live")
	}
}

func TestRetireStopsReserve(t *testing.T) {
	w := NewWorker("a", 2)
	w.Reserve("x")
	if n := w.Retire(); n != 1 {
		t.Fatalf("Retire() = %d, want 1", n)
	}
	if w.Reserve("x") {
		t.Fatal("reserve on a retired worker succeeded")
	}
	if n := w.Retire(); n != 0 {
		t.Fatalf("second Retire() = %d, want 0", n)
	}
}

func TestIdleClosesAtRetireWhenEmpty(t *testing.T) {
	w := NewWorker("a", 2)
	if closed(w.Idle()) {
		t.Fatal("idle closed before retire")
	}
	w.Retire()
	if !closed(w.Idle()) {
		t.Fatal("idle not closed at retire with nothing in flight")
	}
}

func TestIdleClosesAtLastRelease(t *testing.T) {
	w := NewWorker("a", 2)
	w.Reserve("x")
	w.Reserve("y")
	if w.Release("x") {
		t.Fatal("release before retire reported retired")
	}
	w.Reserve("x")
	w.Retire()
	if !w.Release("x") || closed(w.Idle()) {
		t.Fatal("idle closed with a slot still reserved")
	}
	if !w.Release("y") || !closed(w.Idle()) {
		t.Fatal("idle not closed at the last release")
	}
}

func TestAddAndRemove(t *testing.T) {
	a, b := NewWorker("a", 2), NewWorker("b", 2)
	p := New(a)
	p.Add(b)
	before := p.Workers()
	if got := p.Remove("a"); got != a {
		t.Fatalf("Remove(a) = %v", got)
	}
	if got := p.Remove("a"); got != nil {
		t.Fatalf("second Remove(a) = %v, want nil", got)
	}
	if ws := p.Workers(); len(ws) != 1 || ws[0] != b {
		t.Fatalf("workers after remove = %v", ws)
	}
	if len(before) != 2 || before[0] != a || before[1] != b {
		t.Fatalf("a list read before Remove changed: %v", before)
	}
}

func TestAddTwicePanics(t *testing.T) {
	p := New(NewWorker("a", 1))
	defer func() {
		if recover() == nil {
			t.Fatal("adding an ID twice did not panic")
		}
	}()
	p.Add(NewWorker("a", 1))
}

func TestConcurrentAddRemove(t *testing.T) {
	p := New(NewWorker("base", 1))
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			id := string(rune('a' + i))
			for range 200 {
				p.Add(NewWorker(id, 1))
				if p.Remove(id) == nil {
					t.Errorf("worker %s missing", id)
				}
			}
		})
	}
	wg.Go(func() {
		for range 1000 {
			if n, _ := p.Live(); n < 1 {
				t.Errorf("live workers = %d, base worker lost", n)
			}
		}
	})
	wg.Wait()
	if ws := p.Workers(); len(ws) != 1 || ws[0].ID() != "base" {
		t.Fatalf("workers after all removals = %v", ws)
	}
}
