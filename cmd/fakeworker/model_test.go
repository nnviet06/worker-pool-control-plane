package main

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nnviet06/worker-pool-control-plane/internal/picker/slowdown"
)

// A prefill slows a decode 3 times; a decode does not slow a prefill.
const prefillSlowsDecode = `{"source": "fakeworker", "classes": ["prefill", "decode"], "slowdown": [[1, 3], [1, 1]]}`

func loadTable(t *testing.T, in string) *slowdown.Table {
	t.Helper()
	tb, err := slowdown.Parse(strings.NewReader(in))
	if err != nil {
		t.Fatal(err)
	}
	return tb
}

func TestModelLaterArrivalSlowsRunningRequest(t *testing.T) {
	m := newModel(loadTable(t, prefillSlowsDecode))
	t0 := time.Unix(0, 0)
	at := func(d time.Duration) time.Time { return t0.Add(d) }

	decode := m.start("decode", time.Second, at(0))
	if left, _ := m.remaining(decode, at(0)); left != time.Second {
		t.Fatalf("decode alone: %v left, want 1s", left)
	}
	prefill := m.start("prefill", time.Second, at(500*time.Millisecond))
	if left, _ := m.remaining(decode, at(500*time.Millisecond)); left != 1500*time.Millisecond {
		t.Fatalf("decode next to prefill: %v left, want 1.5s", left)
	}
	if left, _ := m.remaining(prefill, at(500*time.Millisecond)); left != time.Second {
		t.Fatalf("prefill next to decode: %v left, want 1s", left)
	}
	m.finish(prefill, at(1500*time.Millisecond))
	left, _ := m.remaining(decode, at(1500*time.Millisecond))
	if want := time.Second / 6; left < want-time.Millisecond || left > want+time.Millisecond {
		t.Fatalf("decode alone again: %v left, want about %v", left, want)
	}
}

func TestModelWithoutTableRunsAtFullSpeed(t *testing.T) {
	m := newModel(nil)
	t0 := time.Unix(0, 0)
	a := m.start("prefill", time.Second, t0)
	m.start("decode", time.Second, t0)
	if left, _ := m.remaining(a, t0.Add(400*time.Millisecond)); left != 600*time.Millisecond {
		t.Fatalf("%v left, want 600ms", left)
	}
}

func TestModelSignalsChange(t *testing.T) {
	m := newModel(nil)
	j := m.start("decode", time.Second, time.Unix(0, 0))
	_, changed := m.remaining(j, time.Unix(0, 0))
	m.start("prefill", time.Second, time.Unix(0, 0))
	select {
	case <-changed:
	default:
		t.Fatal("no signal after a new request")
	}
}

func TestRunTakesLongerNextToSlowingClass(t *testing.T) {
	m := newModel(loadTable(t, prefillSlowsDecode))
	var wg sync.WaitGroup
	var took time.Duration
	wg.Add(2)
	go func() {
		defer wg.Done()
		start := time.Now()
		if err := m.run(context.Background(), "decode", 40*time.Millisecond); err != nil {
			t.Error(err)
		}
		took = time.Since(start)
	}()
	go func() {
		defer wg.Done()
		if err := m.run(context.Background(), "prefill", 40*time.Millisecond); err != nil {
			t.Error(err)
		}
	}()
	wg.Wait()
	if took < 55*time.Millisecond {
		t.Fatalf("decode took %v next to a prefill, want well over its 40ms alone", took)
	}
	if len(m.jobs) != 0 {
		t.Fatalf("%d requests left in the model", len(m.jobs))
	}
}

func TestRunStopsWhenContextEnds(t *testing.T) {
	m := newModel(nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := m.run(ctx, "decode", time.Minute); err != context.DeadlineExceeded {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	if len(m.jobs) != 0 {
		t.Fatal("request still in the model after its context ended")
	}
}
