package main

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	workerpb "github.com/nnviet06/worker-pool-control-plane/api/proto"
	"github.com/nnviet06/worker-pool-control-plane/internal/calibrate"
	"github.com/nnviet06/worker-pool-control-plane/internal/transport"
)

// Every cell is above 1, so a partly busy background must land between 1 and the cell.
const calibrateTable = `{"source": "fakeworker", "classes": ["prefill", "decode"], "slowdown": [[1.5, 3], [1.2, 2]]}`

func calibrateFakeworker(t *testing.T, busy float64) calibrate.Result {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	latency := latencyFlag{defaultClass: 5 * time.Millisecond, "prefill": 80 * time.Millisecond, "decode": 60 * time.Millisecond}
	workerpb.RegisterWorkerServer(gs, newServer(latency, 2, loadTable(t, calibrateTable)))
	healthpb.RegisterHealthServer(gs, health.NewServer())
	go gs.Serve(lis)
	defer gs.Stop()
	client, err := transport.Dial(lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	cfg := calibrate.Config{
		Classes:  []string{"prefill", "decode"},
		Payloads: map[string][]byte{"prefill": []byte(calibrate.Nonce), "decode": []byte(calibrate.Nonce)},
		Ping:     []byte("ping"),
		Rounds:   1, N: 6, Busy: busy,
		Timeout: 5 * time.Second, LeadIn: 50 * time.Millisecond, PingMax: 200 * time.Millisecond,
	}
	cases, err := calibrate.Run(context.Background(), client, cfg, func(calibrate.Record) {})
	if err != nil {
		t.Fatal(err)
	}
	res := calibrate.Analyze(cfg, cases)
	if len(res.Fail) > 0 {
		t.Fatal(res.Fail)
	}
	return res
}

func TestCalibrateFindsFakeworkerTable(t *testing.T) {
	want := loadTable(t, calibrateTable)
	got := calibrateFakeworker(t, 1).Table
	for _, running := range want.Classes {
		for _, measured := range want.Classes {
			w, g := want.Ratio(running, measured), got.Ratio(running, measured)
			if g < 0.87*w || g > 1.13*w {
				t.Errorf("%s next to %s: measured %.2f, table %.2f", measured, running, g, w)
			}
		}
	}
}

func TestCalibratePartlyBusyLandsBetweenOneAndTable(t *testing.T) {
	want := loadTable(t, calibrateTable)
	got := calibrateFakeworker(t, 0.8).Table
	for _, running := range want.Classes {
		for _, measured := range want.Classes {
			w, g := want.Ratio(running, measured), got.Ratio(running, measured)
			if g <= 1 || g >= 1.1*w {
				t.Errorf("%s next to %s at busy 0.8: measured %.2f, want between 1 and %.2f", measured, running, g, w)
			}
		}
	}
}
