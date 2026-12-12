package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/nnviet06/worker-pool-control-plane/internal/calibrate"
	"github.com/nnviet06/worker-pool-control-plane/internal/transport"
)

const (
	calibrateLeadIn  = 2 * time.Second
	calibratePingMax = 2 * time.Second
)

// runCalibrate runs `wpcp calibrate` and returns the exit code; 1 means no table was written.
func runCalibrate(args []string) int {
	fs := flag.NewFlagSet("calibrate", flag.ContinueOnError)
	worker := fs.String("worker", "", "gRPC address of the one worker to calibrate")
	templates := fs.String("templates", "", "payload template per class, in table order, e.g. prefill=p.json,decode=d.json")
	pingPath := fs.String("ping", "", "payload of a short request that shows the worker is idle")
	out := fs.String("out", "slowdown.json", "table file, written only when every case passes")
	rawPath := fs.String("raw", "calibrate.jsonl", "one JSON line per request")
	cfg := calibrate.Config{LeadIn: calibrateLeadIn, PingMax: calibratePingMax}
	fs.IntVar(&cfg.Rounds, "rounds", 3, "rounds; each measures every case once")
	fs.IntVar(&cfg.N, "n", 10, "measured requests per case")
	fs.Float64Var(&cfg.Busy, "busy", 0.8, "share of time the background slot is busy")
	fs.DurationVar(&cfg.Timeout, "timeout", 60*time.Second, "timeout of each request")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *worker == "" {
		fmt.Fprintln(os.Stderr, "wpcp calibrate: -worker is required")
		return 2
	}
	if err := loadPayloads(&cfg, *templates, *pingPath); err != nil {
		fmt.Fprintln(os.Stderr, "wpcp calibrate:", err)
		return 2
	}
	if err := cfg.Check(); err != nil {
		fmt.Fprintln(os.Stderr, "wpcp", err)
		return 2
	}

	client, err := transport.Dial(*worker)
	if err != nil {
		fmt.Fprintln(os.Stderr, "wpcp calibrate:", err)
		return 1
	}
	defer client.Close()
	raw, err := os.Create(*rawPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "wpcp calibrate:", err)
		return 1
	}
	defer raw.Close()
	enc := json.NewEncoder(raw)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cases, runErr := calibrate.Run(ctx, client, cfg, func(q calibrate.Record) { enc.Encode(q) })
	res := calibrate.Analyze(cfg, cases)
	if runErr != nil {
		res.Fail = append(res.Fail, runErr.Error())
		res.Table = nil
	}
	calibrate.WriteReport(os.Stdout, cfg, res)
	if res.Table == nil {
		return 1
	}
	body, err := json.MarshalIndent(res.Table, "", "  ")
	if err == nil {
		err = os.WriteFile(*out, append(body, '\n'), 0o644)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "wpcp calibrate:", err)
		return 1
	}
	fmt.Println("table written to", *out)
	return 0
}

// loadPayloads reads "class=path" templates in order and the ping payload into cfg.
func loadPayloads(cfg *calibrate.Config, templates, pingPath string) error {
	if templates == "" || pingPath == "" {
		return fmt.Errorf("-templates and -ping are required")
	}
	cfg.Payloads = map[string][]byte{}
	for part := range strings.SplitSeq(templates, ",") {
		class, path, ok := strings.Cut(part, "=")
		if !ok || class == "" || path == "" {
			return fmt.Errorf("want class=path, got %q", part)
		}
		if _, dup := cfg.Payloads[class]; dup {
			return fmt.Errorf("class %s listed twice", class)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		cfg.Classes = append(cfg.Classes, class)
		cfg.Payloads[class] = b
	}
	var err error
	cfg.Ping, err = os.ReadFile(pingPath)
	return err
}
