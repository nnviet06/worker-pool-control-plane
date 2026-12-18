package telemetry

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/nnviet06/worker-pool-control-plane/internal/admission"
	"github.com/nnviet06/worker-pool-control-plane/internal/ingress"
	"github.com/nnviet06/worker-pool-control-plane/internal/limiter"
	"github.com/nnviet06/worker-pool-control-plane/internal/picker"
	"github.com/nnviet06/worker-pool-control-plane/internal/pool"
	"github.com/nnviet06/worker-pool-control-plane/internal/queue"
)

func setup() (*Metrics, *pool.Pool, *admission.Controller) {
	p := pool.New(pool.NewWorker("a", 2), pool.NewPendingWorker("b", 2))
	ctrl := admission.New(p, picker.New(p, picker.LeastInFlight{}), limiter.NewStatic(3), queue.Config{Capacity: 4}, time.Now)
	return New(p, ctrl), p, ctrl
}

func TestStateAtRest(t *testing.T) {
	m, p, ctrl := setup()
	w, _, err := ctrl.Acquire(context.Background(), "decode", time.Now().Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	want := `
# HELP wpcp_effective_limit Admission limit in use, bounded by live workers and slots.
# TYPE wpcp_effective_limit gauge
wpcp_effective_limit 2
# HELP wpcp_in_flight Requests holding a worker slot, as admission counts them.
# TYPE wpcp_in_flight gauge
wpcp_in_flight 1
# HELP wpcp_limit Admission limit set by the limiter.
# TYPE wpcp_limit gauge
wpcp_limit 3
# HELP wpcp_queued Requests waiting in the queue.
# TYPE wpcp_queued gauge
wpcp_queued 0
# HELP wpcp_worker_class_in_flight Requests running on the worker by class; zero once the class has run anywhere.
# TYPE wpcp_worker_class_in_flight gauge
wpcp_worker_class_in_flight{class="decode",worker="a"} 1
wpcp_worker_class_in_flight{class="decode",worker="b"} 0
# HELP wpcp_worker_in_flight Requests running on the worker.
# TYPE wpcp_worker_in_flight gauge
wpcp_worker_in_flight{worker="a"} 1
wpcp_worker_in_flight{worker="b"} 0
# HELP wpcp_worker_live 1 if the worker takes new requests, else 0.
# TYPE wpcp_worker_live gauge
wpcp_worker_live{worker="a"} 1
wpcp_worker_live{worker="b"} 0
`
	names := []string{"wpcp_limit", "wpcp_effective_limit", "wpcp_in_flight", "wpcp_queued",
		"wpcp_worker_live", "wpcp_worker_in_flight", "wpcp_worker_class_in_flight"}
	if err := testutil.GatherAndCompare(m.reg, strings.NewReader(want), names...); err != nil {
		t.Fatal(err)
	}

	ctrl.Release(w, "decode", time.Millisecond, true)
	idle := `
# HELP wpcp_worker_class_in_flight Requests running on the worker by class; zero once the class has run anywhere.
# TYPE wpcp_worker_class_in_flight gauge
wpcp_worker_class_in_flight{class="decode",worker="a"} 0
wpcp_worker_class_in_flight{class="decode",worker="b"} 0
`
	if err := testutil.GatherAndCompare(m.reg, strings.NewReader(idle), "wpcp_worker_class_in_flight"); err != nil {
		t.Fatalf("a class seen once is not kept at zero: %v", err)
	}

	p.Remove("b")
	if n, err := testutil.GatherAndCount(m.reg, "wpcp_worker_live"); err != nil || n != 1 {
		t.Fatalf("wpcp_worker_live series = %d, %v; want 1 once b has left", n, err)
	}
}

func TestWrapCountsResponses(t *testing.T) {
	m, _, _ := setup()
	h := m.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			w.Write([]byte("done")) // implicit 200
		case "/reject":
			w.Header().Set(ingress.HeaderReason, string(queue.ReasonQueueFull))
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/bad-gateway":
			w.WriteHeader(http.StatusBadGateway)
		case "/gone":
		}
	}))
	for _, path := range []string{"/ok", "/ok", "/reject", "/bad-gateway", "/gone"} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, path, nil))
	}
	for _, c := range []struct {
		name string
		got  float64
		want float64
	}{
		{"200", testutil.ToFloat64(m.responses.WithLabelValues("200")), 2},
		{"503", testutil.ToFloat64(m.responses.WithLabelValues("503")), 1},
		{"502", testutil.ToFloat64(m.responses.WithLabelValues("502")), 1},
		{"queue_full", testutil.ToFloat64(m.rejections.WithLabelValues("queue_full")), 1},
		{"client gone", testutil.ToFloat64(m.clientGone), 1},
	} {
		if c.got != c.want {
			t.Errorf("%s = %v, want %v", c.name, c.got, c.want)
		}
	}
	if n := testutil.CollectAndCount(m.rejections); n != 1 {
		t.Errorf("rejection series = %d, want only queue_full: a 502 is not a rejection", n)
	}
}

type fakeBudget struct{ grant []bool }

func (b *fakeBudget) TryAcquire() bool {
	ok := b.grant[0]
	b.grant = b.grant[1:]
	return ok
}
func (b *fakeBudget) Release() {}

func TestBudgetCountsGrantedFailovers(t *testing.T) {
	m, _, _ := setup()
	b := m.Budget(&fakeBudget{grant: []bool{false, true, false}})
	for range 3 {
		b.TryAcquire()
	}
	if got := testutil.ToFloat64(m.failovers); got != 1 {
		t.Fatalf("failovers started = %v, want 1: a refused one is a rejection", got)
	}
}

func TestTrackStartsEjectionsAtZero(t *testing.T) {
	m, _, _ := setup()
	m.Track("a")
	if n := testutil.CollectAndCount(m.ejections); n != 1 {
		t.Fatalf("ejection series = %d, want a at zero before its first ejection", n)
	}
	m.Ejected("a")
	if got := testutil.ToFloat64(m.ejections.WithLabelValues("a")); got != 1 {
		t.Fatalf("ejections of a = %v, want 1", got)
	}
}

func TestClassesKeptAtZeroAreBounded(t *testing.T) {
	m, p, _ := setup()
	a := p.Workers()[0]
	for i := range maxClasses + 4 {
		c := pool.Class(fmt.Sprint("c", i))
		a.Reserve(c)
		testutil.GatherAndCount(m.reg) // one scrape sees c running
		a.Release(c)
	}
	if n, err := testutil.GatherAndCount(m.reg, "wpcp_worker_class_in_flight"); err != nil || n != 2*maxClasses {
		t.Fatalf("class series = %d, %v; want %d classes on 2 workers", n, err, maxClasses)
	}
}

func TestForgetDropsEjections(t *testing.T) {
	m, _, _ := setup()
	m.Ejected("a")
	m.Ejected("a")
	m.Ejected("b")
	if got := testutil.ToFloat64(m.ejections.WithLabelValues("a")); got != 2 {
		t.Fatalf("ejections of a = %v, want 2", got)
	}
	m.Forget("a")
	if n := testutil.CollectAndCount(m.ejections); n != 1 {
		t.Fatalf("ejection series = %d, want only b after a is forgotten", n)
	}
}

func TestScrapeUnderLoad(t *testing.T) {
	m, _, ctrl := setup()
	srv := httptest.NewServer(m.Handler())
	defer srv.Close()
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 200 {
				w, _, err := ctrl.Acquire(context.Background(), "decode", time.Now().Add(time.Minute))
				if err == nil {
					ctrl.Release(w, "decode", time.Millisecond, true)
				}
			}
		})
	}
	for range 20 {
		resp, err := http.Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("scrape status %d", resp.StatusCode)
		}
	}
	wg.Wait()
}
