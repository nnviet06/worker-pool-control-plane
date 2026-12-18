package ingress

import (
	"context"
	"net/http"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	workerpb "github.com/nnviet06/worker-pool-control-plane/api/proto"
	"github.com/nnviet06/worker-pool-control-plane/internal/queue"
)

// traced makes e's handler record its spans, returned by the recorder once ended.
func traced(e *env) *tracetest.SpanRecorder {
	sr := tracetest.NewSpanRecorder()
	e.h.tracer = sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr)).Tracer("test")
	return sr
}

func byName(spans []sdktrace.ReadOnlySpan) map[string][]sdktrace.ReadOnlySpan {
	m := map[string][]sdktrace.ReadOnlySpan{}
	for _, s := range spans {
		m[s.Name()] = append(m[s.Name()], s)
	}
	return m
}

func attr(s sdktrace.ReadOnlySpan, key string) attribute.Value {
	for _, kv := range s.Attributes() {
		if string(kv.Key) == key {
			return kv.Value
		}
	}
	return attribute.Value{}
}

func TestTraceOfFailover(t *testing.T) {
	exec := &fakeExec{fn: func(_ context.Context, call int) (*workerpb.ExecuteResponse, error) {
		if call == 1 {
			return nil, status.Error(codes.Unavailable, "")
		}
		return ok, nil
	}}
	e := setup(exec, exec)
	sr := traced(e)
	if rec := serve(e.h, "", safe); rec.Code != http.StatusOK {
		t.Fatalf("got %d, want 200", rec.Code)
	}

	spans := sr.Ended()
	got := byName(spans)
	if len(got["wpcp.request"]) != 1 || len(got["queue.wait"]) != 2 || len(got["placement.pick"]) != 2 || len(got["attempt"]) != 2 {
		t.Fatalf("spans by name: request %d, queue.wait %d, placement.pick %d, attempt %d; want 1, 2, 2, 2",
			len(got["wpcp.request"]), len(got["queue.wait"]), len(got["placement.pick"]), len(got["attempt"]))
	}
	root := got["wpcp.request"][0]
	for _, s := range spans {
		if s.SpanContext().TraceID() != root.SpanContext().TraceID() {
			t.Fatalf("span %s is in another trace", s.Name())
		}
	}
	if code := attr(root, "http.response.status_code").AsInt64(); code != http.StatusOK {
		t.Fatalf("request span has status code %d, want 200", code)
	}

	waits := map[string]bool{}
	for _, s := range got["queue.wait"] {
		waits[s.SpanContext().SpanID().String()] = true
	}
	for _, s := range got["placement.pick"] {
		if !waits[s.Parent().SpanID().String()] {
			t.Fatal("placement.pick is not a child of a queue.wait span")
		}
	}
	first, second := got["placement.pick"][0], got["placement.pick"][1]
	if attr(first, "wpcp.compared").AsInt64() != 2 || attr(first, "wpcp.candidate.1.score").AsFloat64() != 1 || attr(first, "wpcp.candidate.2.score").AsFloat64() != 1 {
		t.Fatalf("first pick: compared %d, scores %v and %v; want 2 workers scored 1",
			attr(first, "wpcp.compared").AsInt64(), attr(first, "wpcp.candidate.1.score"), attr(first, "wpcp.candidate.2.score"))
	}
	if attr(second, "wpcp.compared").AsInt64() != 1 {
		t.Fatalf("failover pick compared %d workers, want only the one it did not fail on", attr(second, "wpcp.compared").AsInt64())
	}

	one, two := got["attempt"][0], got["attempt"][1]
	if attr(one, "wpcp.attempt").AsInt64() != 1 || attr(one, "wpcp.outcome").AsString() != "Unavailable" || one.Status().Code != otelcodes.Error {
		t.Fatalf("attempt 1: n %d, outcome %q, status %v", attr(one, "wpcp.attempt").AsInt64(), attr(one, "wpcp.outcome").AsString(), one.Status().Code)
	}
	if attr(two, "wpcp.attempt").AsInt64() != 2 || attr(two, "wpcp.outcome").AsString() != "ok" {
		t.Fatalf("attempt 2: n %d, outcome %q", attr(two, "wpcp.attempt").AsInt64(), attr(two, "wpcp.outcome").AsString())
	}
	if attr(one, "wpcp.worker").AsString() == attr(two, "wpcp.worker").AsString() {
		t.Fatal("both attempts name the same worker")
	}
}

func TestTraceOfRejection(t *testing.T) {
	e := setup(answer(ok))
	e.workers[0].SetLive(false)
	sr := traced(e)
	serve(e.h, "", nil)

	got := byName(sr.Ended())
	if len(got["queue.wait"]) != 1 || len(got["placement.pick"]) != 0 || len(got["attempt"]) != 0 {
		t.Fatalf("queue.wait %d, placement.pick %d, attempt %d; want 1, 0, 0",
			len(got["queue.wait"]), len(got["placement.pick"]), len(got["attempt"]))
	}
	wait, root := got["queue.wait"][0], got["wpcp.request"][0]
	if attr(wait, "wpcp.reason").AsString() != string(queue.ReasonNoWorker) || wait.Status().Code != otelcodes.Error {
		t.Fatalf("queue.wait reason %q, status %v", attr(wait, "wpcp.reason").AsString(), wait.Status().Code)
	}
	if attr(root, "wpcp.reason").AsString() != string(queue.ReasonNoWorker) || attr(root, "http.response.status_code").AsInt64() != http.StatusServiceUnavailable {
		t.Fatalf("request span reason %q, status code %d", attr(root, "wpcp.reason").AsString(), attr(root, "http.response.status_code").AsInt64())
	}
}
