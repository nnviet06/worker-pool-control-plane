package admission

import (
	"context"
	"testing"
	"time"

	"github.com/nnviet06/worker-pool-control-plane/internal/picker"
	"github.com/nnviet06/worker-pool-control-plane/internal/pool"
)

func TestQueuedRequestGetsItsChoice(t *testing.T) {
	c := newController(newClock(), 1, pool.NewWorker("a", 1))
	held, _, _ := c.Acquire(context.Background(), "x", t0.Add(time.Minute))
	got := make(chan picker.Choice, 1)
	go func() {
		w, ch, err := c.Acquire(context.Background(), "x", t0.Add(time.Minute))
		if err == nil {
			c.Release(w, "x", 0, false)
		}
		got <- ch
	}()
	waitFor(t, func() bool { return c.Stats().Queued == 1 })

	// The queued request is placed under the Release of another request.
	c.Release(held, "x", 0, false)
	if ch := <-got; ch.Chosen != "a" || ch.Compared != 1 || ch.Tries != 1 {
		t.Fatalf("queued request got choice %+v, want worker a, 1 compared, 1 try", ch)
	}
}
