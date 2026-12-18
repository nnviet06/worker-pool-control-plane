// Command wpcp is the worker pool control plane proxy; `wpcp calibrate` measures a slowdown table.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/nnviet06/worker-pool-control-plane/internal/admission"
	"github.com/nnviet06/worker-pool-control-plane/internal/discovery"
	"github.com/nnviet06/worker-pool-control-plane/internal/health"
	"github.com/nnviet06/worker-pool-control-plane/internal/ingress"
	"github.com/nnviet06/worker-pool-control-plane/internal/picker"
	"github.com/nnviet06/worker-pool-control-plane/internal/pool"
	"github.com/nnviet06/worker-pool-control-plane/internal/queue"
	"github.com/nnviet06/worker-pool-control-plane/internal/telemetry"
	"github.com/nnviet06/worker-pool-control-plane/internal/transport"
)

const (
	readHeaderTimeout = 5 * time.Second
	shutdownTimeout   = 10 * time.Second
)

type config struct {
	listen, admin  string
	discoveryName  string
	workers        workersFlag
	k8sService     string
	k8sPort        string
	source         discovery.Source
	cap            int
	queue          queue.Config
	ingress        ingress.Config
	classDeadline  classFlag
	classAttempt   classFlag
	sweep          time.Duration
	health         health.Config
	budgetFloor    int
	budgetFraction float64
	scorerName     string
	slowdownPath   string
	scorer         picker.Scorer
	limiterName    string
	limitTolerance float64
	limitWindow    time.Duration
	otlpEndpoint   string
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "calibrate" {
		os.Exit(runCalibrate(os.Args[2:]))
	}
	var cfg config
	flag.StringVar(&cfg.listen, "listen", "127.0.0.1:8080", "proxy listen address")
	flag.StringVar(&cfg.admin, "admin", "127.0.0.1:9090", "admin listen address for /metrics and /debug/state")
	flag.StringVar(&cfg.discoveryName, "discovery", "static", "worker source: static (-workers) or kubernetes (-k8s-service)")
	flag.Var(&cfg.workers, "workers", "worker list, e.g. a=127.0.0.1:50051,b=127.0.0.1:50052")
	flag.StringVar(&cfg.k8sService, "k8s-service", "", "Service in the proxy's namespace whose ready endpoints are the workers")
	flag.StringVar(&cfg.k8sPort, "k8s-port", "grpc", "name of the workers' gRPC port in that Service")
	flag.IntVar(&cfg.cap, "cap", 2, "requests each worker runs at once")
	flag.IntVar(&cfg.queue.Capacity, "queue", 16, "queue capacity")
	flag.DurationVar(&cfg.queue.MaxWait, "max-queue-wait", 2*time.Second, "longest a request may wait in the queue")
	flag.DurationVar(&cfg.queue.SendFloor, "send-floor", 50*time.Millisecond, "smallest remaining budget worth sending")
	flag.DurationVar(&cfg.ingress.Deadline, "deadline", 5*time.Second, "default request deadline")
	flag.DurationVar(&cfg.ingress.AttemptTimeout, "attempt-timeout", 3*time.Second, "default per-attempt timeout")
	flag.Var(&cfg.classDeadline, "class-deadline", "deadline per class, e.g. prefill=21s,decode=39s; others take -deadline")
	flag.Var(&cfg.classAttempt, "class-attempt-timeout", "attempt timeout per class; others take -attempt-timeout")
	flag.Int64Var(&cfg.ingress.MaxBodyBytes, "max-body", 1<<20, "largest request body in bytes")
	flag.DurationVar(&cfg.sweep, "sweep", 100*time.Millisecond, "queue sweep interval")
	flag.DurationVar(&cfg.health.Interval, "health-interval", 500*time.Millisecond, "health probe interval")
	flag.DurationVar(&cfg.health.ProbeTimeout, "probe-timeout", 200*time.Millisecond, "health probe timeout")
	flag.IntVar(&cfg.health.EjectAfter, "eject-after", 3, "consecutive failures that eject a worker")
	flag.DurationVar(&cfg.health.EjectFor, "eject-for", 5*time.Second, "first ejection period, doubled on each further ejection")
	flag.DurationVar(&cfg.health.EjectMax, "eject-max", time.Minute, "longest ejection period")
	flag.IntVar(&cfg.budgetFloor, "failover-budget-floor", 4, "second attempts always allowed at once, at least -eject-after + -cap - 1")
	flag.Float64Var(&cfg.budgetFraction, "failover-budget-fraction", 0.1, "second attempts allowed as a fraction of requests in flight")
	flag.StringVar(&cfg.scorerName, "scorer", "leastinflight", "placement scorer: leastinflight or contention")
	flag.StringVar(&cfg.slowdownPath, "slowdown", "", "slowdown table file for the contention scorer")
	flag.StringVar(&cfg.limiterName, "limiter", "static", "admission limiter: static or gradient")
	flag.Float64Var(&cfg.limitTolerance, "limit-tolerance", 1.5, "gradient limiter: rtt over baseline read as slowdown")
	flag.DurationVar(&cfg.limitWindow, "limit-window", 2*time.Minute, "gradient limiter: baseline bucket length, the baseline spans one to two")
	flag.StringVar(&cfg.otlpEndpoint, "otlp-endpoint", "", "OTLP gRPC address for request traces, e.g. tempo:4317; empty is off")
	flag.Parse()
	cfg.ingress.SendFloor = cfg.queue.SendFloor
	cfg.ingress.Classes = classTimeouts(cfg.classDeadline, cfg.classAttempt)
	if cfg.sweep <= 0 {
		log.Fatal("wpcp: -sweep must be positive")
	}
	if err := cfg.health.Validate(); err != nil {
		log.Fatal("wpcp: ", err)
	}
	if err := cfg.ingress.Validate(); err != nil {
		log.Fatal("wpcp: ", err)
	}
	// One stopped worker sends up to EjectAfter-1 failed requests, then cap more as it is ejected.
	if least := cfg.health.EjectAfter + cfg.cap - 1; cfg.budgetFloor < least {
		log.Fatalf("wpcp: -failover-budget-floor must be at least -eject-after + -cap - 1 = %d", least)
	}
	var err error
	if cfg.scorer, err = newScorer(cfg.scorerName, cfg.slowdownPath, cfg.cap); err != nil {
		log.Fatal("wpcp: ", err)
	}
	if cfg.source, err = newSource(cfg.discoveryName, cfg.workers, cfg.k8sService, cfg.k8sPort); err != nil {
		log.Fatal("wpcp: ", err)
	}
	if err := run(cfg); err != nil {
		log.Fatal("wpcp: ", err)
	}
}

func run(cfg config) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	p := pool.New()
	lim, err := newLimiter(cfg.limiterName, len(cfg.workers), cfg.cap, cfg.limitTolerance, cfg.limitWindow)
	if err != nil {
		return err
	}
	ctrl := admission.New(p, picker.New(p, cfg.scorer), lim, cfg.queue, time.Now)
	metrics := telemetry.New(p, ctrl)
	cfg.health.OnEject = metrics.Ejected
	checker := health.NewChecker(cfg.health, time.Now)
	dial := func(addr string) (client, error) { return transport.Dial(addr) }
	bounds := func(workers, slots int) { setBounds(lim, workers, slots) }
	set := newWorkerSet(ctx, cfg.cap, dial, p, checker, ctrl, bounds, metrics)
	defer set.Close()
	go func() {
		if err := cfg.source.Watch(ctx, set.Apply); err != nil {
			log.Print("wpcp: discovery: ", err)
		}
	}()
	go checker.Run(ctx)
	go ctrl.Run(ctx, cfg.sweep)
	log.Printf("wpcp: discovery %s, limiter %s, limit %d, scorer %s", cfg.discoveryName, cfg.limiterName, lim.Limit(), cfg.scorerName)

	var tracer trace.Tracer
	if cfg.otlpEndpoint != "" {
		t, flush, err := telemetry.Tracing(cfg.otlpEndpoint)
		if err != nil {
			return err
		}
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
			defer cancel()
			flush(ctx)
		}()
		tracer = t
		log.Printf("wpcp: traces to %s", cfg.otlpEndpoint)
	}

	proxyMux := http.NewServeMux()
	budget := metrics.Budget(health.NewBudget(cfg.budgetFloor, cfg.budgetFraction, ctrl.InFlight))
	proxyMux.Handle("POST /", metrics.Wrap(ingress.New(cfg.ingress, ctrl, set, checker, budget, tracer)))
	adminMux := http.NewServeMux()
	adminMux.Handle("GET /metrics", metrics.Handler())
	adminMux.HandleFunc("GET /debug/state", debugState(p, ctrl))

	servers := []*http.Server{
		{Addr: cfg.listen, Handler: proxyMux, ReadHeaderTimeout: readHeaderTimeout},
		{Addr: cfg.admin, Handler: adminMux, ReadHeaderTimeout: readHeaderTimeout},
	}
	errc := make(chan error, len(servers))
	for _, s := range servers {
		go func() { errc <- s.ListenAndServe() }()
	}
	log.Printf("wpcp: proxy %s, admin %s", cfg.listen, cfg.admin)

	select {
	case <-ctx.Done():
	case err = <-errc:
	}
	shutdown, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	for _, s := range servers {
		s.Shutdown(shutdown)
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

type workerState struct {
	ID       string         `json:"id"`
	Live     bool           `json:"live"`
	Cap      int            `json:"cap"`
	InFlight int            `json:"in_flight"`
	ByClass  map[string]int `json:"by_class"`
}

// debugState serves the control-plane state as JSON.
func debugState(p *pool.Pool, ctrl *admission.Controller) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		var ws []workerState
		for _, worker := range p.Workers() {
			s := worker.Snapshot()
			byClass := make(map[string]int, len(s.ByClass))
			for c, n := range s.ByClass {
				byClass[string(c)] = n
			}
			ws = append(ws, workerState{s.ID, s.Live, s.Cap, s.InFlight, byClass})
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(struct {
			Admission admission.Stats `json:"admission"`
			Workers   []workerState   `json:"workers"`
		}{ctrl.Stats(), ws})
	}
}
