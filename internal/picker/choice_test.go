package picker

import (
	"testing"

	"github.com/nnviet06/worker-pool-control-plane/internal/pool"
)

func TestPickAvoidingRecordsChoice(t *testing.T) {
	a, b := pool.NewWorker("a", 2), pool.NewWorker("b", 2)
	a.Reserve("x")
	w, ch, err := New(pool.New(a, b), LeastInFlight{}).PickAvoiding("x", nil)
	if err != nil {
		t.Fatal(err)
	}
	scores := map[string]float64{ch.Candidates[0].ID: ch.Candidates[0].Score, ch.Candidates[1].ID: ch.Candidates[1].Score}
	if ch.Compared != 2 || scores["a"] != 2 || scores["b"] != 1 {
		t.Fatalf("compared %d with scores %v, want a=2 b=1", ch.Compared, scores)
	}
	if ch.Chosen != w.ID() || ch.Chosen != "b" || ch.Tries != 1 || ch.End.Before(ch.Start) {
		t.Fatalf("chose %s (picked %s) in %d tries from %v to %v", ch.Chosen, w.ID(), ch.Tries, ch.Start, ch.End)
	}

	_, ch, err = New(pool.New(a, b), LeastInFlight{}).PickAvoiding("x", b)
	if err != nil {
		t.Fatal(err)
	}
	if ch.Compared != 1 || ch.Candidates[0].ID != "a" || ch.Chosen != "a" {
		t.Fatalf("avoiding b: compared %d, first candidate %q, chose %s", ch.Compared, ch.Candidates[0].ID, ch.Chosen)
	}
}
