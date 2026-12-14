package main

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

const header = "metric_name,timestamp,metric_value,check,error,error_code,expected_response,group,method,name,proto,scenario,service,status,subproto,tls_version,url,extra_tags,metadata\n"

func row(metric string, ts int64, ms float64, scenario, status string) string {
	return fmt.Sprintf("%s,%d,%f,,,,true,,POST,u,HTTP/1.1,%s,,%s,,,u,,\n", metric, ts, ms, scenario, status)
}

// k6CSV builds 10 requests a second from second 100 to 110, okAt(sec) of them 200, and a fault at 103.
func k6CSV(okAt func(sec int64) int) string {
	var b strings.Builder
	b.WriteString(header)
	for sec := int64(100); sec <= 110; sec++ {
		for i := range 10 {
			status := "503"
			if i < okAt(sec) {
				status = "200"
			}
			b.WriteString(row("http_req_duration", sec, 100, "load", status))
			b.WriteString(row("http_reqs", sec, 1, "load", status)) // other metrics are ignored
		}
	}
	b.WriteString(row("http_req_duration", 103, 2, "fault", "0"))
	return b.String()
}

func analyzeCSV(t *testing.T, csv string, deadline time.Duration) ([]bucket, summary) {
	t.Helper()
	r, err := parse(strings.NewReader(csv), deadline, "fault")
	if err != nil {
		t.Fatal(err)
	}
	buckets, sum, err := analyze(r.samples, r.fault)
	if err != nil {
		t.Fatal(err)
	}
	return buckets, sum
}

func dipAfterFault(until int64) func(int64) int {
	return func(sec int64) int {
		if sec >= 103 && sec < until {
			return 5
		}
		return 10
	}
}

func TestRecoveryAfterADip(t *testing.T) {
	buckets, sum := analyzeCSV(t, k6CSV(dipAfterFault(105)), 5*time.Second)
	if sum.fault != 3*time.Second || sum.preGoodput != 10 {
		t.Fatalf("fault %v, pre-fault goodput %v; want 3s, 10", sum.fault, sum.preGoodput)
	}
	if !sum.recovered || sum.recovery != 2*time.Second {
		t.Fatalf("recovered %v after %v; want 2s", sum.recovered, sum.recovery)
	}
	if sum.requests != 110 || sum.ok != 100 {
		t.Fatalf("ok %d of %d; want 100 of 110", sum.ok, sum.requests)
	}
	var table strings.Builder
	if err := writeTable(&table, buckets); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(table.String(), "\n3,10,5,5.0,0.500\n") {
		t.Fatalf("table has no row for the fault bucket:\n%s", table.String())
	}
}

func TestNoRecoveryWithinTheRun(t *testing.T) {
	_, sum := analyzeCSV(t, k6CSV(dipAfterFault(200)), 5*time.Second)
	if sum.recovered {
		t.Fatalf("recovered after %v while goodput stayed at half", sum.recovery)
	}
}

func TestRecoveryNeedsThreeBucketsInARow(t *testing.T) {
	_, sum := analyzeCSV(t, k6CSV(func(sec int64) int {
		if sec == 103 || sec == 104 || sec == 106 { // 105 alone is back up
			return 5
		}
		return 10
	}), 5*time.Second)
	if !sum.recovered || sum.recovery != 4*time.Second {
		t.Fatalf("recovered %v after %v; want 4s", sum.recovered, sum.recovery)
	}
}

func TestSlowSuccessIsNotGoodput(t *testing.T) {
	_, sum := analyzeCSV(t, k6CSV(dipAfterFault(103)), 50*time.Millisecond)
	if sum.ok != 0 {
		t.Fatalf("%d requests of 100ms counted as goodput under a 50ms deadline", sum.ok)
	}
}

func TestFaultTooEarlyIsAnError(t *testing.T) {
	r, err := parse(strings.NewReader(k6CSV(dipAfterFault(105))), 5*time.Second, "fault")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := analyze(r.samples, time.Unix(100, 0)); err == nil {
		t.Fatal("fault in the first bucket accepted with no pre-fault level")
	}
}

func TestMissingColumnIsAnError(t *testing.T) {
	if _, err := parse(strings.NewReader("metric_name,timestamp\n"), time.Second, "fault"); err == nil {
		t.Fatal("CSV without status and scenario accepted")
	}
}

func TestParseTimeFormats(t *testing.T) {
	for in, want := range map[string]time.Time{
		"1796008310":                          time.Unix(1796008310, 0),
		"2026-11-29T22:11:53.250000000-05:00": time.Date(2026, 11, 29, 22, 11, 53, 250e6, time.FixedZone("", -5*3600)),
	} {
		got, err := parseTime(in)
		if err != nil || !got.Equal(want) {
			t.Errorf("parseTime(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	if _, err := parseTime("yesterday"); err == nil {
		t.Error("parseTime accepted a non-time")
	}
}

func taggedRow(metric string, ts int64, ms float64, status, tags string) string {
	return fmt.Sprintf("%s,%d,%f,,,,true,,POST,u,HTTP/1.1,load,,%s,,,u,%s,\n", metric, ts, ms, status, tags)
}

func TestAroundFault(t *testing.T) {
	csv := header +
		taggedRow("http_req_duration", 101, 100, "503", "class=prefill") +
		taggedRow("failed", 101, 1, "", "class=prefill&reason=queue_full") +
		taggedRow("http_req_duration", 102, 100, "200", "class=decode") +
		taggedRow("http_req_duration", 104, 2000, "502", "class=prefill") + // from 102
		taggedRow("failed", 104, 1, "", "class=prefill&reason=status_502") +
		taggedRow("http_req_duration", 105, 4000, "200", "class=decode") + // from 101
		taggedRow("http_req_duration", 106, 500, "503", "class=prefill") + // from 105.5
		taggedRow("failed", 106, 1, "", "class=prefill&reason=failover_budget") +
		row("http_req_duration", 103, 2, "fault", "0")
	r, err := parse(strings.NewReader(csv), time.Minute, "fault")
	if err != nil {
		t.Fatal(err)
	}
	a := aroundFault(r)
	if a.before != 2 || a.beforeNot200 != 1 {
		t.Errorf("before: %d requests, %d not 200; want 2, 1", a.before, a.beforeNot200)
	}
	if len(a.inFlight) != 2 || a.inFlight[0].class != "decode" || a.inFlight[1].status != "502" {
		t.Errorf("in flight: %+v; want the decode from 101, then the prefill from 102", a.inFlight)
	}
	if got := counts(a.afterByStatus); got != "502=1 503=1" {
		t.Errorf("after by status: %s", got)
	}
	if got := counts(a.afterByReason); got != "failover_budget=1 status_502=1" {
		t.Errorf("after by reason: %s", got)
	}
}
