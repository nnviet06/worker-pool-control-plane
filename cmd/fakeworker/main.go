// Command fakeworker is a gRPC worker for development and fault injection.
// It has a latency per class, an optional slowdown table, a cap, health, and exits on POST /die.
// On SIGTERM it stops taking requests and exits once the ones in flight finish.
package main

import (
	"context"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	workerpb "github.com/nnviet06/worker-pool-control-plane/api/proto"
	"github.com/nnviet06/worker-pool-control-plane/internal/picker/slowdown"
)

func main() {
	grpcAddr := flag.String("grpc", "127.0.0.1:50051", "gRPC listen address")
	adminAddr := flag.String("admin", "127.0.0.1:8081", "admin HTTP listen address")
	capacity := flag.Int("cap", 2, "requests run at once")
	latency := latencyFlag{defaultClass: 200 * time.Millisecond}
	flag.Var(latency, "latency", "service time per class, e.g. default=200ms,prefill=400ms")
	tablePath := flag.String("slowdown", "", "slowdown table file; needs -cap 2")
	flag.Parse()

	var table *slowdown.Table
	if *tablePath != "" {
		if *capacity != 2 {
			log.Fatalf("fakeworker: -slowdown needs -cap 2, got %d", *capacity)
		}
		var err error
		if table, err = slowdown.Load(*tablePath); err != nil {
			log.Fatal("fakeworker: ", err)
		}
	}

	lis, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		log.Fatal(err)
	}
	gs := grpc.NewServer()
	workerpb.RegisterWorkerServer(gs, newServer(latency, *capacity, table))
	healthpb.RegisterHealthServer(gs, health.NewServer())

	mux := http.NewServeMux()
	mux.HandleFunc("POST /die", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		log.Print("fakeworker: exiting on /die")
		os.Exit(1)
	})
	go func() { log.Fatal(http.ListenAndServe(*adminAddr, mux)) }()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log.Printf("fakeworker: grpc %s, admin %s, cap %d, latency %s, slowdown %q", *grpcAddr, *adminAddr, *capacity, latency, *tablePath)
	if err := serve(ctx, gs, lis); err != nil {
		log.Fatal(err)
	}
	log.Print("fakeworker: stopped")
}

// serve runs gs on lis until ctx ends, then refuses new requests and returns once the rest finish.
func serve(ctx context.Context, gs *grpc.Server, lis net.Listener) error {
	errc := make(chan error, 1)
	go func() { errc <- gs.Serve(lis) }()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	log.Print("fakeworker: stopping after the requests in flight")
	gs.GracefulStop()
	return <-errc
}
