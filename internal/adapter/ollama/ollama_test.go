package ollama

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	workerpb "github.com/nnviet06/worker-pool-control-plane/api/proto"
)

func newWorker(url string) *Worker {
	return NewWorker(Config{URL: url, Model: "fixed", NumThread: 6})
}

func execute(w *Worker, payload string) (*workerpb.ExecuteResponse, error) {
	return w.Execute(context.Background(), &workerpb.ExecuteRequest{Class: "decode", Payload: []byte(payload)})
}

func TestExecuteForwardsAndFixesSettings(t *testing.T) {
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/generate" {
			t.Errorf("path %s", r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		json.Unmarshal(body, &got)
		io.WriteString(w, `{"response": "ok", "prompt_eval_duration": 250000000, "eval_duration": 1500000000}`)
	}))
	defer srv.Close()

	resp, err := execute(newWorker(srv.URL), `{"model": "other", "stream": true, "prompt": "hi", "keep_alive": 0,
		"options": {"num_thread": 2, "num_predict": 200}}`)
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetStatus() != 200 || string(resp.GetPayload()) == "" {
		t.Fatalf("resp = %v", resp)
	}
	if tm := resp.GetTimingsMs(); tm["prompt_eval"] != 250 || tm["eval"] != 1500 {
		t.Errorf("timings %v, want prompt_eval 250 and eval 1500", tm)
	}
	opts, _ := got["options"].(map[string]any)
	if _, ok := got["keep_alive"]; ok {
		t.Errorf("keep_alive reached Ollama: %v", got)
	}
	if got["model"] != "fixed" || got["stream"] != false || got["prompt"] != "hi" ||
		opts["num_thread"] != 6.0 || opts["num_predict"] != 200.0 {
		t.Errorf("Ollama got %v", got)
	}
}

func TestExecuteAddsOptionsWhenMissing(t *testing.T) {
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		json.Unmarshal(body, &got)
		io.WriteString(w, `{}`)
	}))
	defer srv.Close()
	if _, err := execute(newWorker(srv.URL), `{"prompt": "hi"}`); err != nil {
		t.Fatal(err)
	}
	if opts, _ := got["options"].(map[string]any); opts["num_thread"] != 6.0 {
		t.Errorf("Ollama got %v", got)
	}
}

func TestExecuteRejectsBadPayload(t *testing.T) {
	w := newWorker("http://127.0.0.1:1")
	for _, p := range []string{"", "not json", "[1]", `{"options": 3}`} {
		resp, err := execute(w, p)
		if err != nil || resp.GetStatus() != http.StatusBadRequest {
			t.Errorf("payload %q: resp %v, err %v; want status 400", p, resp, err)
		}
	}
}

func TestExecuteStatusMapping(t *testing.T) {
	for _, c := range []struct {
		code       int
		wantStatus int32
		wantErr    codes.Code
	}{
		{http.StatusNotFound, http.StatusNotFound, codes.OK},
		{http.StatusInternalServerError, 0, codes.Internal},
		{http.StatusServiceUnavailable, 0, codes.Internal},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(c.code)
			io.WriteString(w, `{"error": "x"}`)
		}))
		resp, err := execute(newWorker(srv.URL), `{}`)
		srv.Close()
		if status.Code(err) != c.wantErr || resp.GetStatus() != c.wantStatus {
			t.Errorf("HTTP %d: resp %v, err %v", c.code, resp, err)
		}
	}
}

func TestExecuteUnreachableIsUnavailable(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()
	if _, err := execute(newWorker(url), `{}`); status.Code(err) != codes.Unavailable {
		t.Fatalf("err = %v, want Unavailable", err)
	}
}

func TestExecuteCancelReachesOllama(t *testing.T) {
	gone := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.ReadAll(r.Body) // the server notices a closed connection only once the body is read
		<-r.Context().Done()
		close(gone)
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := newWorker(srv.URL).Execute(ctx, &workerpb.ExecuteRequest{Payload: []byte(`{}`)})
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	select {
	case <-gone:
	case <-time.After(time.Second):
		t.Fatal("Ollama side never saw the request end")
	}
}

func TestHealth(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/version" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		io.WriteString(w, `{"version": "0.0.0"}`)
	}))
	h := NewHealth(srv.URL)
	resp, err := h.Check(context.Background(), &healthpb.HealthCheckRequest{})
	if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("Ollama up: %v, %v; want SERVING", resp, err)
	}
	srv.Close()
	resp, err = h.Check(context.Background(), &healthpb.HealthCheckRequest{})
	if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("Ollama down: %v, %v; want NOT_SERVING", resp, err)
	}
}
