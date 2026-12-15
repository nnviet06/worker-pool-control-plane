package main

import (
	"cmp"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// multiples of the alone median reported next to goodput; they are not deadlines of their own.
var multiples = []float64{2, 3}

type config struct {
	duration time.Duration
	deadline classDurations
	alone    classDurations
	bins     time.Duration // zero for the report
	scenario string        // k6 scenario to keep; empty keeps all
}

// check needs a deadline and an alone median for every class, and nothing else.
func (c config) check() error {
	if c.duration <= 0 {
		return errors.New("-duration must be positive")
	}
	if len(c.deadline) == 0 {
		return errors.New("-deadline is required")
	}
	for class := range c.deadline {
		if _, ok := c.alone[class]; !ok {
			return fmt.Errorf("-alone has no %s", class)
		}
	}
	if len(c.alone) != len(c.deadline) {
		return errors.New("-alone and -deadline name different classes")
	}
	return nil
}

func (c config) classes() []string {
	out := make([]string, 0, len(c.deadline))
	for class := range c.deadline {
		out = append(out, class)
	}
	slices.Sort(out)
	return out
}

// request is one finished http_req_duration row.
type request struct {
	class  string
	ms     float64
	status string
	at     time.Time // when it finished, as k6 stamps it
}

// run holds what parse keeps from one k6 CSV.
type run struct {
	name     string
	requests []request
	failed   map[[2]string]int // class, reason
}

// parse reads request durations and failure counts of scenario, or of all when empty, by class.
func parse(r io.Reader, scenario string) (run, error) {
	cr := csv.NewReader(r)
	header, err := cr.Read()
	if err != nil {
		return run{}, fmt.Errorf("read header: %w", err)
	}
	col := map[string]int{}
	for i, name := range header {
		col[name] = i
	}
	for _, name := range []string{"metric_name", "timestamp", "metric_value", "scenario", "status", "extra_tags"} {
		if _, ok := col[name]; !ok {
			return run{}, fmt.Errorf("missing column %q", name)
		}
	}
	out := run{failed: map[[2]string]int{}}
	for {
		rec, err := cr.Read()
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return run{}, err
		}
		metric := rec[col["metric_name"]]
		if metric != "http_req_duration" && metric != "failed" {
			continue
		}
		if scenario != "" && rec[col["scenario"]] != scenario {
			continue
		}
		tags, err := url.ParseQuery(rec[col["extra_tags"]])
		if err != nil {
			return run{}, fmt.Errorf("extra_tags %q: %w", rec[col["extra_tags"]], err)
		}
		class := tags.Get("class")
		if class == "" {
			return run{}, fmt.Errorf("%s row without a class tag", metric)
		}
		v, err := strconv.ParseFloat(rec[col["metric_value"]], 64)
		if err != nil {
			return run{}, fmt.Errorf("value %q: %w", rec[col["metric_value"]], err)
		}
		if metric == "failed" {
			out.failed[[2]string{class, tags.Get("reason")}] += int(v)
			continue
		}
		at, err := parseTime(rec[col["timestamp"]])
		if err != nil {
			return run{}, err
		}
		out.requests = append(out.requests, request{class, v, rec[col["status"]], at})
	}
}

// classStats sums up one class in one or more runs.
type classStats struct {
	sent, ok int
	within   []int // per multiple: 200 within that many alone medians
	lat      []latency
}

// latency is a request that ran on a worker; cut marks a 504, which is only a lower bound.
type latency struct {
	ms  float64
	cut bool
}

func stats(cfg config, class string, rs ...run) classStats {
	s := classStats{within: make([]int, len(multiples))}
	deadline, alone := ms(cfg.deadline[class]), ms(cfg.alone[class])
	for _, r := range rs {
		for _, q := range r.requests {
			if q.class != class {
				continue
			}
			s.sent++
			switch q.status {
			case "200":
				if q.ms <= deadline {
					s.ok++
				}
				for i, m := range multiples {
					if q.ms <= m*alone {
						s.within[i]++
					}
				}
				s.lat = append(s.lat, latency{q.ms, false})
			case "504":
				s.lat = append(s.lat, latency{q.ms, true})
			}
		}
	}
	slices.SortFunc(s.lat, func(a, b latency) int { return cmp.Compare(a.ms, b.ms) })
	return s
}

// percentile returns the nearest-rank value at p, with ">=" when it is a cut request.
func (s classStats) percentile(p float64) string {
	if len(s.lat) == 0 {
		return "-"
	}
	l := s.lat[max(0, int(math.Ceil(p*float64(len(s.lat))))-1)]
	v := fmt.Sprintf("%.1f", l.ms/1000)
	if l.cut {
		return ">=" + v
	}
	return v
}

func write(w io.Writer, cfg config, runs []run) {
	classes := cfg.classes()
	secs := cfg.duration.Seconds()
	fmt.Fprintf(w, "deadlines %s, alone %s, %s per run\n", cfg.deadline, cfg.alone, cfg.duration)
	fmt.Fprintln(w, "goodput: 200 within the class deadline, per second; latency in s over requests that ran,")
	fmt.Fprintln(w, ">= marks a 504; within Nx: 200 within N alone medians under these deadlines, not goodput")
	var goodputs []float64
	for _, r := range runs {
		var sent, ok int
		perClass := make([]classStats, len(classes))
		for i, c := range classes {
			perClass[i] = stats(cfg, c, r)
			sent += perClass[i].sent
			ok += perClass[i].ok
		}
		goodputs = append(goodputs, float64(ok)/secs)
		fmt.Fprintf(w, "\n%s: goodput %.3f/s of %.3f/s sent\n", r.name, float64(ok)/secs, float64(sent)/secs)
		fmt.Fprintf(w, "  %-8s %5s %5s %7s %7s %7s %9s %9s\n", "class", "sent", "ok", "p50", "p95", "p99", "within 2x", "within 3x")
		for i, c := range classes {
			s := perClass[i]
			fmt.Fprintf(w, "  %-8s %5d %5d %7s %7s %7s %9s %9s\n", c, s.sent, s.ok,
				s.percentile(0.5), s.percentile(0.95), s.percentile(0.99), share(s.within[0], s.sent), share(s.within[1], s.sent))
		}
		fmt.Fprintf(w, "  failures: %s\n", failures(r.failed))
	}
	fmt.Fprintf(w, "\nall %d runs: goodput range %.3f–%.3f/s\n", len(runs), slices.Min(goodputs), slices.Max(goodputs))
	for _, c := range classes {
		s := stats(cfg, c, runs...)
		fmt.Fprintf(w, "  %-8s p99 %s s over %d requests\n", c, s.percentile(0.99), len(s.lat))
	}
}

// writeBins writes, per run and bin of finish time, requests done and 200 within the deadline as CSV.
func writeBins(w io.Writer, cfg config, runs []run, bin time.Duration) {
	fmt.Fprintln(w, "run,start_s,done,ok,goodput")
	for _, r := range runs {
		var done []request
		for _, q := range r.requests {
			if _, ok := cfg.deadline[q.class]; ok {
				done = append(done, q)
			}
		}
		if len(done) == 0 {
			continue
		}
		start, last := done[0].at, done[0].at
		for _, q := range done {
			start, last = minTime(start, q.at), maxTime(last, q.at)
		}
		start = start.Truncate(bin)
		counts := make([][2]int, int(last.Sub(start)/bin)+1) // done, ok
		for _, q := range done {
			c := &counts[q.at.Sub(start)/bin]
			c[0]++
			if q.status == "200" && q.ms <= ms(cfg.deadline[q.class]) {
				c[1]++
			}
		}
		for i, c := range counts {
			fmt.Fprintf(w, "%s,%g,%d,%d,%.3f\n", filepath.Base(r.name), (time.Duration(i) * bin).Seconds(), c[0], c[1], float64(c[1])/bin.Seconds())
		}
	}
}

// parseTime accepts k6's two time formats: unix seconds and RFC 3339 with nanoseconds.
func parseTime(s string) (time.Time, error) {
	if sec, err := strconv.ParseInt(s, 10, 64); err == nil {
		return time.Unix(sec, 0), nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("timestamp %q: want unix seconds or RFC 3339", s)
	}
	return t, nil
}

func minTime(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

func maxTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

func share(n, of int) string {
	if of == 0 {
		return "-"
	}
	return fmt.Sprintf("%.0f%%", 100*float64(n)/float64(of))
}

func failures(m map[[2]string]int) string {
	if len(m) == 0 {
		return "none"
	}
	keys := make([][2]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b [2]string) int { return strings.Compare(a[0]+a[1], b[0]+b[1]) })
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s %s %d", k[0], k[1], m[k]))
	}
	return strings.Join(parts, ", ")
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
