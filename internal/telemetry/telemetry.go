// Package telemetry exports control-plane state and outcomes to Prometheus, and traces over OTLP.
// State is read at scrape time; outcomes are counted by wrappers and hooks around the core.
// It is for dashboards and traces only, never a source of published numbers.
package telemetry

import (
	"net/http"
	"slices"
	"strconv"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/nnviet06/worker-pool-control-plane/internal/admission"
	"github.com/nnviet06/worker-pool-control-plane/internal/ingress"
	"github.com/nnviet06/worker-pool-control-plane/internal/pool"
)

// Metrics holds the proxy's registry and the counters its hooks feed.
type Metrics struct {
	reg        *prometheus.Registry
	responses  *prometheus.CounterVec
	rejections *prometheus.CounterVec
	clientGone prometheus.Counter
	failovers  prometheus.Counter
	ejections  *prometheus.CounterVec
}

// New returns metrics that read the state of p and ctrl on each scrape.
func New(p *pool.Pool, ctrl *admission.Controller) *Metrics {
	m := &Metrics{
		reg: prometheus.NewRegistry(),
		responses: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "wpcp_responses_total",
			Help: "Responses by HTTP status code, rejections included.",
		}, []string{"code"}),
		rejections: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "wpcp_rejections_total",
			Help: "503 responses by X-Wpcp-Reason; also counted in wpcp_responses_total.",
		}, []string{"reason"}),
		clientGone: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "wpcp_client_gone_total",
			Help: "Requests whose client left before any response was written.",
		}),
		failovers: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "wpcp_failovers_started_total",
			Help: "Second attempts granted by the failover budget; placement may still reject them.",
		}),
		ejections: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "wpcp_ejections_total",
			Help: "Ejections by worker, while the worker is in the set.",
		}, []string{"worker"}),
	}
	m.reg.MustRegister(m.responses, m.rejections, m.clientGone, m.failovers, m.ejections,
		&state{pool: p, ctrl: ctrl},
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}

// Handler serves the registry in the Prometheus text format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{})
}

// Wrap counts each response of h by status code, and each rejection by reason.
func (m *Metrics) Wrap(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &recorder{ResponseWriter: w}
		h.ServeHTTP(rec, r)
		// The ingress writes nothing once the client is gone; net/http would report 200.
		if rec.code == 0 {
			m.clientGone.Inc()
			return
		}
		m.responses.WithLabelValues(strconv.Itoa(rec.code)).Inc()
		if reason := w.Header().Get(ingress.HeaderReason); rec.code == http.StatusServiceUnavailable && reason != "" {
			m.rejections.WithLabelValues(reason).Inc()
		}
	})
}

// Budget returns b counting each second attempt it grants.
func (m *Metrics) Budget(b ingress.Budget) ingress.Budget {
	return &budget{Budget: b, granted: m.failovers}
}

// Ejected counts one ejection of worker id; it is health's OnEject hook.
func (m *Metrics) Ejected(id string) { m.ejections.WithLabelValues(id).Inc() }

// Track starts worker id's ejection count at zero, so its first ejection shows as an increase.
func (m *Metrics) Track(id string) { m.ejections.WithLabelValues(id) }

// Forget drops the series of worker id, once health no longer tracks it.
func (m *Metrics) Forget(id string) { m.ejections.DeleteLabelValues(id) }

// recorder keeps the first status code written through it; 0 means nothing was written.
type recorder struct {
	http.ResponseWriter
	code int
}

func (r *recorder) WriteHeader(code int) {
	if r.code == 0 {
		r.code = code
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *recorder) Write(b []byte) (int, error) {
	if r.code == 0 {
		r.code = http.StatusOK
	}
	return r.ResponseWriter.Write(b)
}

type budget struct {
	ingress.Budget
	granted prometheus.Counter
}

func (b *budget) TryAcquire() bool {
	ok := b.Budget.TryAcquire()
	if ok {
		b.granted.Inc()
	}
	return ok
}

var (
	descLimit     = prometheus.NewDesc("wpcp_limit", "Admission limit set by the limiter.", nil, nil)
	descEffective = prometheus.NewDesc("wpcp_effective_limit", "Admission limit in use, bounded by live workers and slots.", nil, nil)
	descInFlight  = prometheus.NewDesc("wpcp_in_flight", "Requests holding a worker slot, as admission counts them.", nil, nil)
	descQueued    = prometheus.NewDesc("wpcp_queued", "Requests waiting in the queue.", nil, nil)
	descLive      = prometheus.NewDesc("wpcp_worker_live", "1 if the worker takes new requests, else 0.", []string{"worker"}, nil)
	descCap       = prometheus.NewDesc("wpcp_worker_capacity", "Requests the worker runs at once.", []string{"worker"}, nil)
	descWorkerIn  = prometheus.NewDesc("wpcp_worker_in_flight", "Requests running on the worker.", []string{"worker"}, nil)
	descClassIn   = prometheus.NewDesc("wpcp_worker_class_in_flight", "Requests running on the worker by class; zero once the class has run anywhere.", []string{"worker", "class"}, nil)
)

// maxClasses bounds the classes reported at zero; a class name comes from the client.
const maxClasses = 16

// state reads the controller and the workers on each scrape; the two reads are not one snapshot.
type state struct {
	pool *pool.Pool
	ctrl *admission.Controller

	mu   sync.Mutex
	seen []pool.Class // classes reported on every worker, at zero when none run
}

func (s *state) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{descLimit, descEffective, descInFlight, descQueued, descLive, descCap, descWorkerIn, descClassIn} {
		ch <- d
	}
}

func (s *state) Collect(ch chan<- prometheus.Metric) {
	st := s.ctrl.Stats()
	gauge := func(d *prometheus.Desc, v int, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, float64(v), labels...)
	}
	gauge(descLimit, st.Limit)
	gauge(descEffective, st.Effective)
	gauge(descInFlight, st.InFlight)
	gauge(descQueued, st.Queued)
	var states []pool.State
	for _, w := range s.pool.Workers() {
		states = append(states, w.Snapshot())
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, ws := range states {
		for c := range ws.ByClass {
			if len(s.seen) < maxClasses && !slices.Contains(s.seen, c) {
				s.seen = append(s.seen, c)
			}
		}
	}
	for _, ws := range states {
		live := 0
		if ws.Live {
			live = 1
		}
		gauge(descLive, live, ws.ID)
		gauge(descCap, ws.Cap, ws.ID)
		gauge(descWorkerIn, ws.InFlight, ws.ID)
		for _, c := range s.seen {
			gauge(descClassIn, ws.ByClass[c], ws.ID, string(c))
		}
		for c, n := range ws.ByClass {
			if !slices.Contains(s.seen, c) {
				gauge(descClassIn, n, ws.ID, string(c))
			}
		}
	}
}
