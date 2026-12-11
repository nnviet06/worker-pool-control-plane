package main

import (
	"strings"
	"testing"

	"github.com/nnviet06/worker-pool-control-plane/experiments/probe/probelog"
)

func TestCheck(t *testing.T) {
	tests := []struct {
		name  string
		class string
		g     genResponse
		valid bool
	}{
		{"prefill", probelog.Prefill, genResponse{PromptEvalCount: 912, EvalCount: 1}, true},
		{"prefill too short", probelog.Prefill, genResponse{PromptEvalCount: 300, EvalCount: 1}, false},
		{"decode", probelog.Decode, genResponse{PromptEvalCount: 20, EvalCount: 200}, true},
		{"decode stopped early", probelog.Decode, genResponse{PromptEvalCount: 20, EvalCount: 143}, false},
		{"decode prompt too long", probelog.Decode, genResponse{PromptEvalCount: 900, EvalCount: 200}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := check(tt.class, tt.g) == ""; got != tt.valid {
				t.Errorf("valid %t, want %t (%q)", got, tt.valid, check(tt.class, tt.g))
			}
		})
	}
}

func TestPromptPrefixDiffers(t *testing.T) {
	a, _ := prompt(probelog.Decode)
	b, _ := prompt(probelog.Decode)
	if a == b || !strings.HasSuffix(a, decodePrompt) {
		t.Errorf("prompts %q and %q: want different prefixes, same body", a, b)
	}
	p, predict := prompt(probelog.Prefill)
	if n := len(strings.Fields(p)); n != prefillWords+1 || predict != 1 {
		t.Errorf("prefill: %d fields, num_predict %d", n, predict)
	}
}

func TestSettledOnlyInBoundedCasesPastHalf(t *testing.T) {
	if settled(probelog.CaseSame, 5, 10) {
		t.Error("5 of 10: the median can still fall under the timeout")
	}
	if !settled(probelog.CaseSame, 6, 10) {
		t.Error("6 of 10: the median is settled")
	}
	if settled(probelog.CaseCross, 9, 10) {
		t.Error("cross-set timeouts must keep counting against the case")
	}
	if !settled(probelog.CaseDP, 11, 20) || settled(probelog.CaseDP, 10, 20) {
		t.Error("0b d|p: settled from 11 of 20, not at 10")
	}
	if settled(probelog.CaseD, 20, 20) {
		t.Error("0b alone cases are never settled")
	}
}

func TestCasesFilter(t *testing.T) {
	cs, err := casesFor(config{exp: "0b", cases: "p|d,d"})
	if err != nil {
		t.Fatal(err)
	}
	if len(cs) != 2 || cs[0].name != probelog.CasePD || cs[1].name != probelog.CaseD {
		t.Errorf("got %v", cs)
	}
	if _, err := casesFor(config{exp: "0a", cases: "p"}); err == nil {
		t.Error("want an error for a 0b case in 0a")
	}
}
