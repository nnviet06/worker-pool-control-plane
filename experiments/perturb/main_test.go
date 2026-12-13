package main

import (
	"strings"
	"testing"

	"github.com/nnviet06/worker-pool-control-plane/internal/picker/slowdown"
)

func table(t *testing.T, cells string) *slowdown.Table {
	t.Helper()
	tb, err := slowdown.Parse(strings.NewReader(`{"source": "fakeworker", "classes": ["prefill", "decode"], "slowdown": ` + cells + `}`))
	if err != nil {
		t.Fatal(err)
	}
	return tb
}

func TestFlipsComparesPairTotals(t *testing.T) {
	exact := table(t, `[[1.5, 2.5], [1.1, 1.2]]`) // prefill keeps to prefill, decode to decode
	for _, c := range []struct {
		cells string
		want  int
	}{
		{`[[1.5, 2.5], [1.1, 1.2]]`, 0},
		{`[[1.5, 1.1], [2.5, 1.2]]`, 0}, // cross cells swapped: same pair totals, same choices
		{`[[1.5, 1.6], [1.1, 1.2]]`, 1}, // p+d 2.7 under p+p 3.0: prefill flips, decode does not
		{`[[1.21, 1.51], [0.56, 1.63]]`, 2},
	} {
		if got := flips(exact, table(t, c.cells)); len(got) != c.want {
			t.Errorf("%s: flips %v, want %d", c.cells, got, c.want)
		}
	}
}
