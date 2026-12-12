package main

import (
	"errors"
	"fmt"

	"github.com/nnviet06/worker-pool-control-plane/internal/picker"
	"github.com/nnviet06/worker-pool-control-plane/internal/picker/slowdown"
)

// newScorer builds the scorer named by -scorer; the contention scorer needs a table and cap 2.
func newScorer(name, tablePath string, cap int) (picker.Scorer, error) {
	switch name {
	case "leastinflight":
		if tablePath != "" {
			return nil, errors.New("-slowdown needs -scorer contention")
		}
		return picker.LeastInFlight{}, nil
	case "contention":
		if tablePath == "" {
			return nil, errors.New("-scorer contention needs -slowdown")
		}
		if cap != 2 {
			return nil, fmt.Errorf("-scorer contention needs -cap 2, got %d", cap)
		}
		t, err := slowdown.Load(tablePath)
		if err != nil {
			return nil, err
		}
		return picker.Contention{Table: t}, nil
	}
	return nil, fmt.Errorf("-scorer %q, want leastinflight or contention", name)
}
