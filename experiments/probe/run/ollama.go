// Ollama side of the runner: request shapes, prompts and the checks that mark a request invalid.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"

	"github.com/nnviet06/worker-pool-control-plane/experiments/probe/probelog"
)

const (
	prefillWords = 900
	decodeTokens = 200
	decodePrompt = "Write a long story about a ship."
)

var words = []string{"alpha", "river", "stone", "cloud", "engine", "signal", "harbor", "window"}

type genRequest struct {
	Model   string         `json:"model"`
	Prompt  string         `json:"prompt"`
	Stream  bool           `json:"stream"`
	Raw     bool           `json:"raw"`
	Options map[string]any `json:"options"`
}

type genResponse struct {
	PromptEvalCount    int    `json:"prompt_eval_count"`
	PromptEvalDuration int64  `json:"prompt_eval_duration"`
	EvalCount          int    `json:"eval_count"`
	EvalDuration       int64  `json:"eval_duration"`
	Error              string `json:"error"`
}

// prompt returns a prompt of the class and its num_predict. The random prefix comes first so
// Ollama cannot reuse a stored prompt prefix (design §5).
func prompt(class string) (string, int) {
	var b strings.Builder
	fmt.Fprintf(&b, "[%016x] ", rand.Uint64())
	if class == probelog.Decode {
		b.WriteString(decodePrompt)
		return b.String(), decodeTokens
	}
	for i := range prefillWords {
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(words[rand.IntN(len(words))])
	}
	return b.String(), 1
}

// generate sends one non-streaming request and fills status, timings and validity of rec.
func generate(ctx context.Context, client *http.Client, url, model, class string,
	timeout time.Duration, rec *probelog.Request) {
	p, predict := prompt(class)
	body, err := json.Marshal(genRequest{
		Model:   model,
		Prompt:  p,
		Raw:     true,
		Options: map[string]any{"num_predict": predict, "temperature": 0},
	})
	if err != nil {
		rec.Status, rec.Err = probelog.StatusError, err.Error()
		return
	}
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(rctx, http.MethodPost, url+"/api/generate", bytes.NewReader(body))
	if err != nil {
		rec.Status, rec.Err = probelog.StatusError, err.Error()
		return
	}
	req.Header.Set("Content-Type", "application/json")

	rec.Start = time.Now()
	defer func() { rec.WallMs = float64(time.Since(rec.Start)) / float64(time.Millisecond) }()
	fail := func(err error) {
		rec.Status, rec.Err = probelog.StatusError, err.Error()
		if errors.Is(rctx.Err(), context.DeadlineExceeded) {
			rec.Status = probelog.StatusTimeout
		}
	}
	resp, err := client.Do(req)
	if err != nil {
		fail(err)
		return
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		fail(err)
		return
	}
	var g genResponse
	if err := json.Unmarshal(raw, &g); err != nil || resp.StatusCode != http.StatusOK || g.Error != "" {
		rec.Status = probelog.StatusError
		rec.Err = fmt.Sprintf("HTTP %d: %.200s", resp.StatusCode, raw)
		return
	}
	rec.Status = probelog.StatusOK
	rec.PromptTokens, rec.EvalTokens = g.PromptEvalCount, g.EvalCount
	rec.PromptMs = float64(g.PromptEvalDuration) / 1e6
	rec.EvalMs = float64(g.EvalDuration) / 1e6
	rec.Invalid = check(class, g)
}

// ping sends a one-token request and returns how long the worker took to answer it.
func ping(ctx context.Context, client *http.Client, url, model string) (time.Duration, error) {
	body, err := json.Marshal(genRequest{Model: model, Prompt: "hi", Options: map[string]any{"num_predict": 1}})
	if err != nil {
		return 0, err
	}
	rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(rctx, http.MethodPost, url+"/api/generate", bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		return 0, err
	}
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return time.Since(start), nil
}

// check returns why a finished request does not have the shape of its class, or "" if it does.
// A decode that stops before decodeTokens (end of sequence) would shorten its latency.
func check(class string, g genResponse) string {
	if class == probelog.Prefill {
		if g.PromptEvalCount < 800 || g.PromptEvalCount > 1100 {
			return fmt.Sprintf("prompt tokens %d", g.PromptEvalCount)
		}
		return ""
	}
	if g.PromptEvalCount < 10 || g.PromptEvalCount > 40 {
		return fmt.Sprintf("prompt tokens %d", g.PromptEvalCount)
	}
	if g.EvalCount != decodeTokens {
		return fmt.Sprintf("eval tokens %d", g.EvalCount)
	}
	return ""
}
