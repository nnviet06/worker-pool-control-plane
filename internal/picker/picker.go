// Package picker places a request: power of two choices over a Scorer, then a slot reservation.
package picker

import (
	"errors"
	"math/rand/v2"

	"github.com/nnviet06/worker-pool-control-plane/internal/picker/slowdown"
	"github.com/nnviet06/worker-pool-control-plane/internal/pool"
)

// Scorer returns the expected cost of placing class c on a worker in state w; lower is better.
type Scorer interface {
	Score(w pool.State, c pool.Class) float64
}

// LeastInFlight scores a worker by its in-flight count plus the new request.
type LeastInFlight struct{}

// Score implements Scorer.
func (LeastInFlight) Score(w pool.State, _ pool.Class) float64 {
	return float64(w.InFlight + 1)
}

// Contention scores a worker by its load and how much the new and running requests slow each other.
type Contention struct {
	Table *slowdown.Table
}

// Score implements Scorer; with cap 2 at most one class is running, and an empty worker counts 2.
func (s Contention) Score(w pool.State, c pool.Class) float64 {
	pair := 2.0
	for r := range w.ByClass {
		pair = s.Table.Ratio(string(r), string(c)) + s.Table.Ratio(string(c), string(r))
	}
	return float64(w.InFlight+1) * pair
}

var (
	// ErrNoWorker means no worker in the pool is live.
	ErrNoWorker = errors.New("picker: no live worker")
	// ErrNoSlot means workers are live but no slot could be reserved.
	ErrNoSlot = errors.New("picker: no free slot")
)

// Picker chooses a worker for each request.
type Picker struct {
	pool   *pool.Pool
	scorer Scorer
}

// New returns a picker over p using scorer s.
func New(p *pool.Pool, s Scorer) *Picker {
	return &Picker{pool: p, scorer: s}
}

// Pick reserves a slot for class c on a worker; the caller frees it with Release on that worker.
// If a reservation loses a race, Pick scores one new pair, then returns ErrNoSlot.
func (p *Picker) Pick(c pool.Class) (*pool.Worker, error) {
	return p.PickAvoiding(c, nil)
}

// PickAvoiding is Pick that never chooses avoid; ErrNoSlot if only avoid has a free slot.
// A failover needs it: a worker that fails fast has nothing in flight and would score best.
func (p *Picker) PickAvoiding(c pool.Class, avoid *pool.Worker) (*pool.Worker, error) {
	for range 2 {
		w, err := p.choose(c, avoid)
		if err != nil {
			return nil, err
		}
		if w.Reserve(c) {
			return w, nil
		}
	}
	return nil, ErrNoSlot
}

type candidate struct {
	w *pool.Worker
	s pool.State
}

// choose returns the lower-scored of two random free workers other than avoid.
func (p *Picker) choose(c pool.Class, avoid *pool.Worker) (*pool.Worker, error) {
	var cands []candidate
	live := false
	for _, w := range p.pool.Workers() {
		s := w.Snapshot()
		live = live || s.Live
		if s.Free() && w != avoid {
			cands = append(cands, candidate{w, s})
		}
	}
	switch {
	case !live:
		return nil, ErrNoWorker
	case len(cands) == 0:
		return nil, ErrNoSlot
	case len(cands) == 1:
		return cands[0].w, nil
	}
	i := rand.IntN(len(cands))
	j := rand.IntN(len(cands) - 1)
	if j >= i {
		j++
	}
	a, b := cands[i], cands[j]
	if p.scorer.Score(b.s, c) < p.scorer.Score(a.s, c) {
		return b.w, nil
	}
	return a.w, nil
}
