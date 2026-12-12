package picker

import (
	"strings"
	"testing"

	"github.com/nnviet06/worker-pool-control-plane/internal/picker/slowdown"
	"github.com/nnviet06/worker-pool-control-plane/internal/pool"
)

func table(t *testing.T, in string) *slowdown.Table {
	t.Helper()
	tb, err := slowdown.Parse(strings.NewReader(in))
	if err != nil {
		t.Fatal(err)
	}
	return tb
}

func running(id string, classes ...pool.Class) *pool.Worker {
	w := pool.NewWorker(id, 2)
	for _, c := range classes {
		w.Reserve(c)
	}
	return w
}

func TestContentionScore(t *testing.T) {
	s := Contention{Table: table(t, `{"source": "fakeworker", "classes": ["p", "d"], "slowdown": [[1.5, 2.5], [1.1, 1.2]]}`)}
	cases := []struct {
		name string
		w    *pool.Worker
		c    pool.Class
		want float64
	}{
		{"empty worker", running("a"), "p", 2},
		{"p next to p", running("a", "p"), "p", 2 * (1.5 + 1.5)},
		{"p next to d", running("a", "d"), "p", 2 * (1.1 + 2.5)},
		{"d next to d", running("a", "d"), "d", 2 * (1.2 + 1.2)},
		{"class not in the table", running("a", "p"), "other", 2 * 2},
	}
	for _, c := range cases {
		if got := s.Score(c.w.Snapshot(), c.c); got != c.want {
			t.Errorf("%s: score %v, want %v", c.name, got, c.want)
		}
	}
}

func TestContentionWithFlatTableMatchesLeastInFlight(t *testing.T) {
	s := Contention{Table: table(t, `{"source": "fakeworker", "classes": ["p", "d"], "slowdown": [[1, 1], [1, 1]]}`)}
	for _, w := range []*pool.Worker{running("a"), running("b", "p"), running("c", "d")} {
		for _, c := range []pool.Class{"p", "d"} {
			want := 2 * LeastInFlight{}.Score(w.Snapshot(), c)
			if got := s.Score(w.Snapshot(), c); got != want {
				t.Errorf("%s, class %s: score %v, want %v", w.ID(), c, got, want)
			}
		}
	}
}

func TestPickKeepsClassesApart(t *testing.T) {
	s := Contention{Table: table(t, `{"source": "fakeworker", "classes": ["p", "d"], "slowdown": [[1.5, 2.5], [1.1, 1.2]]}`)}
	withP, withD := running("withP", "p"), running("withD", "d")
	p := New(pool.New(withP, withD), s)
	for range 50 {
		for c, want := range map[pool.Class]*pool.Worker{"p": withP, "d": withD} {
			w, err := p.Pick(c)
			if err != nil {
				t.Fatal(err)
			}
			if w != want {
				t.Fatalf("class %s placed on %s, want %s", c, w.ID(), want.ID())
			}
			w.Release(c)
		}
	}
}
