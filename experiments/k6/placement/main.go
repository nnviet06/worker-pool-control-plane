// Command placement reports k6 runs of experiments 2a, 2b and 3: goodput, latency, failures.
// Give all runs of one config together; each file is one run.
// With -bins, it writes goodput per bin of finish time for every run as CSV instead.
//
//	go run ./experiments/k6/placement -duration 20m -deadline prefill=21s,decode=39s \
//	    -alone prefill=4017ms,decode=7710ms run1.csv run2.csv run3.csv
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"time"
)

func main() {
	cfg := config{deadline: classDurations{}, alone: classDurations{}}
	flag.DurationVar(&cfg.duration, "duration", 20*time.Minute, "offered-load window of each run")
	flag.Var(cfg.deadline, "deadline", "deadline per class sent by the run, e.g. prefill=20s,decode=40s")
	flag.Var(cfg.alone, "alone", "alone median per class from calibrate, e.g. prefill=3946ms,decode=7981ms")
	flag.DurationVar(&cfg.bins, "bins", 0, "write goodput per bin of this width as CSV instead of the report")
	flag.StringVar(&cfg.scenario, "scenario", "", "k6 scenario to report, e.g. load; empty reports all")
	flag.Parse()
	if err := report(os.Stdout, cfg, flag.Args()); err != nil {
		fmt.Fprintln(os.Stderr, "placement:", err)
		os.Exit(1)
	}
}

func report(w io.Writer, cfg config, paths []string) error {
	if len(paths) == 0 {
		return fmt.Errorf("no k6 CSV given")
	}
	if err := cfg.check(); err != nil {
		return err
	}
	runs := make([]run, 0, len(paths))
	for _, p := range paths {
		f, err := os.Open(p)
		if err != nil {
			return err
		}
		r, err := parse(f, cfg.scenario)
		f.Close()
		if err != nil {
			return fmt.Errorf("%s: %w", p, err)
		}
		r.name = p
		runs = append(runs, r)
	}
	if cfg.bins > 0 {
		writeBins(w, cfg, runs, cfg.bins)
		return nil
	}
	write(w, cfg, runs)
	return nil
}

// classDurations parses class=duration pairs.
type classDurations map[string]time.Duration

func (c classDurations) String() string {
	parts := make([]string, 0, len(c))
	for k, v := range c {
		parts = append(parts, k+"="+v.String())
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

func (c classDurations) Set(s string) error {
	for part := range strings.SplitSeq(s, ",") {
		class, value, ok := strings.Cut(part, "=")
		if !ok || class == "" {
			return fmt.Errorf("want class=duration, got %q", part)
		}
		d, err := time.ParseDuration(value)
		if err != nil || d <= 0 {
			return fmt.Errorf("class %s: want a positive duration, got %q", class, value)
		}
		c[class] = d
	}
	return nil
}
