package main

import (
	"cmp"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Recovery rules, fixed before any run so a result is never tuned after the fact.
const (
	bucketSize       = time.Second
	recoveredShare   = 0.9 // of the pre-fault goodput
	recoveredBuckets = 3   // in a row
)

// sample is one finished request; ok means status 200 within the deadline.
type sample struct {
	at       time.Time // when it finished, as k6 stamps it
	duration time.Duration
	status   string
	class    string // the class tag, if the script sets one
	ok       bool
}

func (s sample) start() time.Time { return s.at.Add(-s.duration) }

// failure is one row of the scripts' failed counter: a request that did not return 200.
type failure struct {
	at     time.Time
	reason string // X-Wpcp-Reason, or status_N without one
}

// run is what parse keeps from a k6 CSV: the requests and the moment the worker was stopped.
type run struct {
	samples  []sample
	failures []failure
	fault    time.Time // zero if the run holds no fault request
}

type bucket struct {
	start    time.Duration // from the start of the first bucket
	requests int
	ok       int
}

func (b bucket) goodput() float64 { return float64(b.ok) / bucketSize.Seconds() }

type summary struct {
	fault      time.Duration // from the start of the first bucket
	preGoodput float64
	requests   int
	ok         int
	recovered  bool
	recovery   time.Duration // from the fault to the start of the first recovered bucket
}

// parse reads the http_req_duration rows of a k6 CSV; rows of faultScenario mark the fault.
func parse(r io.Reader, deadline time.Duration, faultScenario string) (run, error) {
	cr := csv.NewReader(r)
	header, err := cr.Read()
	if err != nil {
		return run{}, fmt.Errorf("read header: %w", err)
	}
	col := make(map[string]int, len(header))
	for i, name := range header {
		col[name] = i
	}
	for _, name := range []string{"metric_name", "timestamp", "metric_value", "scenario", "status"} {
		if _, ok := col[name]; !ok {
			return run{}, fmt.Errorf("missing column %q", name)
		}
	}

	var out run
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
		at, err := parseTime(rec[col["timestamp"]])
		if err != nil {
			return run{}, err
		}
		var tags url.Values
		if i, ok := col["extra_tags"]; ok {
			if tags, err = url.ParseQuery(rec[i]); err != nil {
				return run{}, fmt.Errorf("extra_tags %q: %w", rec[i], err)
			}
		}
		if metric == "failed" {
			out.failures = append(out.failures, failure{at, tags.Get("reason")})
			continue
		}
		if rec[col["scenario"]] == faultScenario {
			if out.fault.IsZero() {
				out.fault = at
			}
			continue
		}
		ms, err := strconv.ParseFloat(rec[col["metric_value"]], 64)
		if err != nil {
			return run{}, fmt.Errorf("duration %q: %w", rec[col["metric_value"]], err)
		}
		d := time.Duration(ms * float64(time.Millisecond))
		status := rec[col["status"]]
		ok := status == "200" && d <= deadline
		out.samples = append(out.samples, sample{at, d, status, tags.Get("class"), ok})
	}
}

// around is the requests of one run sorted against its fault.
type around struct {
	before        int            // finished at or before the fault
	beforeNot200  int            // of those, not status 200
	inFlight      []sample       // started before the fault and finished after it
	afterByStatus map[string]int // finished after the fault and not 200, by status
	afterByReason map[string]int // the same from the failed counter, by reason
}

// aroundFault sorts the requests of r by where they sit against the fault.
func aroundFault(r run) around {
	a := around{afterByStatus: map[string]int{}, afterByReason: map[string]int{}}
	for _, s := range r.samples {
		switch {
		case !s.at.After(r.fault):
			a.before++
			if s.status != "200" {
				a.beforeNot200++
			}
		case s.start().Before(r.fault):
			a.inFlight = append(a.inFlight, s)
			fallthrough
		default:
			if s.status != "200" {
				a.afterByStatus[s.status]++
			}
		}
	}
	for _, f := range r.failures {
		if f.at.After(r.fault) {
			a.afterByReason[f.reason]++
		}
	}
	slices.SortFunc(a.inFlight, func(x, y sample) int { return x.start().Compare(y.start()) })
	return a
}

// writeAround writes the requests near the fault in plain lines.
func writeAround(w io.Writer, a around, fault time.Time) {
	fmt.Fprintf(w, "before the fault:  %d requests, %d not 200\n", a.before, a.beforeNot200)
	ok := 0
	for _, s := range a.inFlight {
		if s.status == "200" {
			ok++
		}
	}
	fmt.Fprintf(w, "in flight at it:   %d requests, %d returned 200\n", len(a.inFlight), ok)
	for _, s := range a.inFlight {
		class := cmp.Or(s.class, "-")
		fmt.Fprintf(w, "  %-8s status %-4s %8.1fs total, %6.1fs in at the fault\n",
			class, s.status, s.duration.Seconds(), fault.Sub(s.start()).Seconds())
	}
	fmt.Fprintf(w, "after it, not 200: by status %s, by reason %s\n",
		counts(a.afterByStatus), counts(a.afterByReason))
}

// counts writes a map as k=v pairs in key order, or "none".
func counts(m map[string]int) string {
	if len(m) == 0 {
		return "none"
	}
	var parts []string
	for _, k := range slices.Sorted(maps.Keys(m)) {
		parts = append(parts, fmt.Sprintf("%s=%d", k, m[k]))
	}
	return strings.Join(parts, " ")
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

// analyze buckets the samples and finds the recovery; the partial first and last buckets never count.
func analyze(samples []sample, fault time.Time) ([]bucket, summary, error) {
	if len(samples) == 0 {
		return nil, summary{}, errors.New("no requests in the run")
	}
	first, last := samples[0].at, samples[0].at
	for _, s := range samples {
		first, last = minTime(first, s.at), maxTime(last, s.at)
	}
	start := first.Truncate(bucketSize)
	buckets := make([]bucket, int(last.Sub(start)/bucketSize)+1)
	for i := range buckets {
		buckets[i].start = time.Duration(i) * bucketSize
	}
	sum := summary{fault: fault.Sub(start)}
	for _, s := range samples {
		b := &buckets[s.at.Sub(start)/bucketSize]
		b.requests++
		sum.requests++
		if s.ok {
			b.ok++
			sum.ok++
		}
	}

	faultIdx := int(sum.fault / bucketSize)
	if faultIdx < 2 || faultIdx >= len(buckets) {
		return nil, summary{}, errors.New("the fault needs a full bucket before it and requests after it")
	}
	for _, b := range buckets[1:faultIdx] {
		sum.preGoodput += b.goodput()
	}
	sum.preGoodput /= float64(faultIdx - 1)

	for i := faultIdx; i+recoveredBuckets <= len(buckets)-1; i++ {
		if recoveredFrom(buckets[i:i+recoveredBuckets], sum.preGoodput) {
			sum.recovered = true
			sum.recovery = max(buckets[i].start-sum.fault, 0)
			break
		}
	}
	return buckets, sum, nil
}

func recoveredFrom(window []bucket, pre float64) bool {
	for _, b := range window {
		if b.goodput() < recoveredShare*pre {
			return false
		}
	}
	return true
}

// writeTable writes one CSV row per bucket.
func writeTable(w io.Writer, buckets []bucket) error {
	cw := csv.NewWriter(w)
	cw.Write([]string{"t_s", "requests", "ok", "goodput_rps", "success_rate"})
	for _, b := range buckets {
		rate := 0.0
		if b.requests > 0 {
			rate = float64(b.ok) / float64(b.requests)
		}
		cw.Write([]string{
			strconv.Itoa(int(b.start / time.Second)),
			strconv.Itoa(b.requests),
			strconv.Itoa(b.ok),
			strconv.FormatFloat(b.goodput(), 'f', 1, 64),
			strconv.FormatFloat(rate, 'f', 3, 64),
		})
	}
	cw.Flush()
	return cw.Error()
}

// writeSummary writes the one-run verdict in plain lines.
func writeSummary(w io.Writer, s summary) {
	fmt.Fprintf(w, "fault at:          %v\n", s.fault)
	fmt.Fprintf(w, "pre-fault goodput: %.1f/s\n", s.preGoodput)
	fmt.Fprintf(w, "success rate:      %.1f%% (%d/%d)\n", 100*float64(s.ok)/float64(s.requests), s.ok, s.requests)
	if s.recovered {
		fmt.Fprintf(w, "recovery:          %v\n", s.recovery)
	} else {
		fmt.Fprintln(w, "recovery:          not recovered within the run")
	}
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
