// Package picker places a request: power of two choices over a Scorer, then a slot reservation.
package picker

import (
	"errors"
	"math/rand/v2"
	"time"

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

// Candidate is a worker placement compared and its score.
type Candidate struct {
	ID    string
	Score float64
}

// Choice records a successful placement: the workers compared, the one reserved, and when.
type Choice struct {
	Candidates [2]Candidate
	Compared   int // 1 when only one worker was free, which then has no score
	Chosen     string
	Tries      int // above 1 when the chosen slot was taken before it could be reserved
	Start, End time.Time
}

// Picker chooses a worker for each request.
type Picker struct {
	pool   *pool.Pool
	scorer Scorer
}

// New returns a picker over p using scorer s.
func New(p *pool.Pool, s Scorer) *Picker {
	return &Picker{pool: p, scorer: s}
}

// Pick reserves a slot for class c, freed by Release on that worker; ErrNoSlot after 2 lost races.
func (p *Picker) Pick(c pool.Class) (*pool.Worker, error) {
	w, _, err := p.PickAvoiding(c, nil)
	return w, err
}

// PickAvoiding is Pick that never chooses avoid, plus the choice; ErrNoSlot if only avoid is free.
func (p *Picker) PickAvoiding(c pool.Class, avoid *pool.Worker) (*pool.Worker, Choice, error) {
	ch := Choice{Start: time.Now()}
	for ch.Tries < 2 {
		ch.Tries++
		w, err := p.choose(c, avoid, &ch)
		if err != nil {
			return nil, Choice{}, err
		}
		if w.Reserve(c) {
			ch.Chosen = w.ID()
			ch.End = time.Now()
			return w, ch, nil
		}
	}
	return nil, Choice{}, ErrNoSlot
}

type candidate struct {
	w *pool.Worker
	s pool.State
}

// choose returns the lower-scored of two random free workers other than avoid, noted in ch.
func (p *Picker) choose(c pool.Class, avoid *pool.Worker, ch *Choice) (*pool.Worker, error) {
	var cands []candidate
	live := false
	for _, w := range p.pool.Workers() {
		s := w.Snapshot()
		live = live || s.Live
		// A worker that fails fast has nothing in flight and would score best for a failover.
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
		ch.Candidates, ch.Compared = [2]Candidate{{ID: cands[0].s.ID}}, 1
		return cands[0].w, nil
	}
	i := rand.IntN(len(cands))
	j := rand.IntN(len(cands) - 1)
	if j >= i {
		j++
	}
	a, b := cands[i], cands[j]
	sa, sb := p.scorer.Score(a.s, c), p.scorer.Score(b.s, c)
	ch.Candidates, ch.Compared = [2]Candidate{{a.s.ID, sa}, {b.s.ID, sb}}, 2
	if sb < sa {
		return b.w, nil
	}
	return a.w, nil
}
