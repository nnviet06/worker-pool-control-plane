// Command ollama-adapter serves the worker gRPC API in front of one Ollama endpoint.
package main

import (
	"flag"
	"log"
	"net"

	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	workerpb "github.com/nnviet06/worker-pool-control-plane/api/proto"
	"github.com/nnviet06/worker-pool-control-plane/internal/adapter/ollama"
)

func main() {
	grpcAddr := flag.String("grpc", "127.0.0.1:50051", "gRPC listen address")
	var cfg ollama.Config
	flag.StringVar(&cfg.URL, "ollama", "http://127.0.0.1:11434", "Ollama base URL")
	flag.StringVar(&cfg.Model, "model", "llama32-1b-q4-t6", "model every request runs on")
	flag.IntVar(&cfg.NumThread, "num-thread", 6, "threads every request runs with")
	flag.Parse()
	if cfg.URL == "" || cfg.Model == "" || cfg.NumThread < 1 {
		log.Fatal("ollama-adapter: -ollama, -model and a positive -num-thread are required")
	}

	lis, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		log.Fatal(err)
	}
	gs := grpc.NewServer()
	workerpb.RegisterWorkerServer(gs, ollama.NewWorker(cfg))
	healthpb.RegisterHealthServer(gs, ollama.NewHealth(cfg.URL))
	log.Printf("ollama-adapter: grpc %s, ollama %s, model %s, %d threads", *grpcAddr, cfg.URL, cfg.Model, cfg.NumThread)
	log.Fatal(gs.Serve(lis))
}
