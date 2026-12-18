package main

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"

	workerpb "github.com/nnviet06/worker-pool-control-plane/api/proto"
)

func TestServeFinishesRequestsInFlightOnStop(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	workerpb.RegisterWorkerServer(gs, newServer(latencyFlag{defaultClass: 300 * time.Millisecond}, 2, nil))
	ctx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	var returned time.Time
	go func() {
		err := serve(ctx, gs, lis)
		returned = time.Now()
		served <- err
	}()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := workerpb.NewWorkerClient(conn)
	inFlight := make(chan error, 1)
	go func() {
		_, err := client.Execute(context.Background(), &workerpb.ExecuteRequest{Class: "x"})
		inFlight <- err
	}()
	time.Sleep(100 * time.Millisecond) // the request is running, with about 200ms left
	stop()
	stopped := time.Now()
	// The client leaves READY once it has the server's GOAWAY; a request sent before may still run.
	for end := time.Now().Add(2 * time.Second); conn.GetState() == connectivity.Ready; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the client still sees the server ready after the stop")
		}
	}

	short, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := client.Execute(short, &workerpb.ExecuteRequest{Class: "x"}); err == nil {
		t.Fatal("a request after the stop was served")
	}
	if err := <-inFlight; err != nil {
		t.Fatalf("request in flight at the stop failed: %v", err)
	}
	if err := <-served; err != nil {
		t.Fatalf("serve returned %v, want nil", err)
	}
	if waited := returned.Sub(stopped); waited < 150*time.Millisecond {
		t.Fatalf("serve returned %v after the stop, before the request in flight could finish", waited)
	}
}
