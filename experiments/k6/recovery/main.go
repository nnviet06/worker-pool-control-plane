// Command recovery turns one k6 run of experiment 1 into goodput per second and a recovery time.
// It also sorts the requests around the fault; the table goes to stdout as CSV, the rest to stderr.
//
//	k6 run --out csv=run.csv experiments/k6/worker-death.js
//	go run ./experiments/k6/recovery -in run.csv > series.csv
package main

import (
	"flag"
	"fmt"
	"os"
	"time"
)

func main() {
	in := flag.String("in", "", "k6 CSV written with --out csv")
	deadline := flag.Duration("deadline", 5*time.Second, "request deadline; a slower 200 is not goodput")
	faultScenario := flag.String("fault-scenario", "fault", "k6 scenario whose request stops the worker")
	faultAt := flag.String("fault-at", "", "fault time, unix seconds or RFC 3339, when the run holds no fault request")
	flag.Parse()
	if err := runMain(*in, *deadline, *faultScenario, *faultAt); err != nil {
		fmt.Fprintln(os.Stderr, "recovery:", err)
		os.Exit(1)
	}
}

func runMain(in string, deadline time.Duration, faultScenario, faultAt string) error {
	if in == "" {
		return fmt.Errorf("-in is required")
	}
	f, err := os.Open(in)
	if err != nil {
		return err
	}
	defer f.Close()
	r, err := parse(f, deadline, faultScenario)
	if err != nil {
		return err
	}
	if faultAt != "" {
		if r.fault, err = parseTime(faultAt); err != nil {
			return fmt.Errorf("-fault-at: %w", err)
		}
	}
	if r.fault.IsZero() {
		return fmt.Errorf("no %q request in the run and no -fault-at", faultScenario)
	}
	buckets, sum, err := analyze(r.samples, r.fault)
	if err != nil {
		return err
	}
	if err := writeTable(os.Stdout, buckets); err != nil {
		return err
	}
	writeSummary(os.Stderr, sum)
	writeAround(os.Stderr, aroundFault(r), r.fault)
	return nil
}
