package main

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

const header = "metric_name,timestamp,metric_value,check,error,error_code,expected_response,group,method,name,proto,scenario,service,status,subproto,tls_version,url,extra_tags,metadata\n"

func row(metric, value, status, tags string) string {
	return metric + ",2026-12-13T07:01:53.8455246+07:00," + value + ",,,,,,POST,,,rate,," + status + ",,,," + tags + ",\n"
}

func testConfig() config {
	return config{
		duration: 10 * time.Second,
		deadline: classDurations{"prefill": 20 * time.Second, "decode": 40 * time.Second},
		alone:    classDurations{"prefill": 4 * time.Second, "decode": 8 * time.Second},
	}
}

func TestParseKeepsClassAndFailures(t *testing.T) {
	csv := header +
		row("http_req_duration", "5000", "200", "class=prefill") +
		row("http_reqs", "1", "200", "class=prefill") +
		row("http_req_duration", "40100", "504", "class=decode") +
		row("failed", "1", "", "reason=status_504&class=decode") +
		row("failed", "1", "", "reason=queue_full&class=decode") +
		row("failed", "1", "", "class=decode&reason=queue_full")
	r, err := parse(strings.NewReader(csv))
	if err != nil {
		t.Fatal(err)
	}
	if len(r.requests) != 2 || r.requests[0] != (request{"prefill", 5000, "200"}) {
		t.Fatalf("requests %v", r.requests)
	}
	if r.failed[[2]string{"decode", "queue_full"}] != 2 || r.failed[[2]string{"decode", "status_504"}] != 1 {
		t.Fatalf("failed %v", r.failed)
	}
}

func TestParseNeedsClassTag(t *testing.T) {
	if _, err := parse(strings.NewReader(header + row("http_req_duration", "5", "200", ""))); err == nil {
		t.Fatal("row without a class accepted")
	}
}

func TestStatsCountsGoodputAndMarksCutRequests(t *testing.T) {
	r := run{requests: []request{
		{"prefill", 5000, "200"},  // within 2x and 3x
		{"prefill", 10000, "200"}, // within 3x only
		{"prefill", 21000, "200"}, // after the deadline: not goodput
		{"prefill", 20050, "504"}, // cut at the deadline
		{"prefill", 300, "503"},   // never ran
	}}
	s := stats(testConfig(), "prefill", r)
	if s.sent != 5 || s.ok != 2 || s.within[0] != 1 || s.within[1] != 2 || len(s.lat) != 4 {
		t.Fatalf("stats %+v", s)
	}
	if got := s.percentile(0.5); got != "10.0" {
		t.Errorf("p50 %s, want 10.0", got)
	}
	if got := s.percentile(0.75); got != ">=20.1" {
		t.Errorf("p75 %s, want >=20.1: a cut request is only a lower bound", got)
	}
}

func TestConfigCheck(t *testing.T) {
	if err := testConfig().check(); err != nil {
		t.Fatal(err)
	}
	c := testConfig()
	delete(c.alone, "decode")
	if c.check() == nil {
		t.Error("missing alone median accepted")
	}
	c = testConfig()
	c.alone["other"] = time.Second
	if c.check() == nil {
		t.Error("extra alone class accepted")
	}
}

func TestWriteReportsEachRunAndThePool(t *testing.T) {
	r := run{name: "run1", requests: []request{{"prefill", 5000, "200"}, {"decode", 9000, "200"}}, failed: map[[2]string]int{}}
	var b bytes.Buffer
	write(&b, testConfig(), []run{r, r})
	out := b.String()
	for _, want := range []string{"run1: goodput 0.200/s of 0.200/s sent", "failures: none", "all 2 runs: goodput range 0.200–0.200/s", "decode   p99 9.0 s over 2 requests"} {
		if !strings.Contains(out, want) {
			t.Errorf("report lacks %q:\n%s", want, out)
		}
	}
}
