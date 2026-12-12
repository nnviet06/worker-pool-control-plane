package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/nnviet06/worker-pool-control-plane/internal/picker"
)

func TestNewScorer(t *testing.T) {
	path := filepath.Join(t.TempDir(), "table.json")
	err := os.WriteFile(path, []byte(`{"source": "fakeworker", "classes": ["p"], "slowdown": [[1]]}`), 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if s, err := newScorer("leastinflight", "", 2); err != nil || s != (picker.LeastInFlight{}) {
		t.Errorf("leastinflight: %v, %v", s, err)
	}
	if s, err := newScorer("contention", path, 2); err != nil {
		t.Errorf("contention: %v", err)
	} else if _, ok := s.(picker.Contention); !ok {
		t.Errorf("contention: got %T", s)
	}
	for name, args := range map[string]struct {
		scorer, path string
		cap          int
	}{
		"unknown scorer":       {"random", "", 2},
		"table without scorer": {"leastinflight", path, 2},
		"contention, no table": {"contention", "", 2},
		"contention, cap 3":    {"contention", path, 3},
		"contention, no file":  {"contention", filepath.Join(t.TempDir(), "missing.json"), 2},
	} {
		if _, err := newScorer(args.scorer, args.path, args.cap); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
