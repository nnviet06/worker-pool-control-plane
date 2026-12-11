package main

import (
	"math"
	"testing"

	"github.com/nnviet06/worker-pool-control-plane/experiments/probe/probelog"
)

const timeoutMs = 60000

// reqs builds n valid measured requests of one round, case and class, each taking ms on the clock.
func reqs(round int, cas, class string, ms float64, n int) []probelog.Request {
	out := make([]probelog.Request, n)
	for i := range out {
		out[i] = probelog.Request{Type: probelog.TypeRequest, Round: round, Case: cas, Class: class,
			Role: probelog.RoleMeasured, Status: probelog.StatusOK, WallMs: ms, PromptMs: ms}
	}
	return out
}

// timeouts builds n measured requests of one round, case and class that timed out.
func timeouts(round int, cas, class string, n int) []probelog.Request {
	out := reqs(round, cas, class, 0, n)
	for i := range out {
		out[i].Status = probelog.StatusTimeout
	}
	return out
}

// run0a builds rounds of 0a where cross and same slow both classes by the given factors.
func run0a(cross, same []float64) []probelog.Request {
	var out []probelog.Request
	for i := range cross {
		r := i + 1
		for _, class := range []string{probelog.Prefill, probelog.Decode} {
			out = append(out, reqs(r, probelog.CaseAlone, class, 100, 5)...)
			out = append(out, reqs(r, probelog.CaseCross, class, 100*cross[i], 5)...)
			out = append(out, reqs(r, probelog.CaseSame, class, 100*same[i], 5)...)
		}
	}
	return out
}

// run0b builds rounds of 0b with alone medians of 100 ms and the given slowdowns per round.
func run0b(pp, pd, dp, dd []float64) []probelog.Request {
	var rs []probelog.Request
	for i := range pp {
		r := i + 1
		rs = append(rs, reqs(r, probelog.CaseP, probelog.Prefill, 100, 5)...)
		rs = append(rs, reqs(r, probelog.CaseD, probelog.Decode, 100, 5)...)
		rs = append(rs, reqs(r, probelog.CasePP, probelog.Prefill, 100*pp[i], 5)...)
		rs = append(rs, reqs(r, probelog.CasePD, probelog.Prefill, 100*pd[i], 5)...)
		rs = append(rs, reqs(r, probelog.CaseDP, probelog.Decode, 100*dp[i], 5)...)
		rs = append(rs, reqs(r, probelog.CaseDD, probelog.Decode, 100*dd[i], 5)...)
	}
	return rs
}

// dropCase removes the measured requests of one case and class.
func dropCase(rs []probelog.Request, cas, class string) []probelog.Request {
	var out []probelog.Request
	for _, q := range rs {
		if q.Case != cas || q.Class != class {
			out = append(out, q)
		}
	}
	return out
}

func TestMedian(t *testing.T) {
	if got := median([]float64{3, 1, 2}); got != 2 {
		t.Errorf("odd: got %v, want 2", got)
	}
	if got := median([]float64{4, 1, 3, 2}); got != 2.5 {
		t.Errorf("even: got %v, want 2.5", got)
	}
	if got := median(nil); !math.IsNaN(got) {
		t.Errorf("empty: got %v, want NaN", got)
	}
}

func TestMedianIsLowerBoundOnlyWhenTimeoutsReachIt(t *testing.T) {
	tests := []struct {
		ok, timedOut int
		lower        bool
	}{
		{2, 1, false}, // n=3: median is the 2nd of 3, still a real request
		{1, 2, true},
		{3, 1, false}, // n=4: both median positions are real requests
		{2, 2, true},  // n=4: the upper median position is a timeout
		{5, 0, false},
	}
	for _, tt := range tests {
		rs := append(reqs(1, probelog.CaseSame, probelog.Decode, 100, tt.ok),
			timeouts(1, probelog.CaseSame, probelog.Decode, tt.timedOut)...)
		g := groupMeasured(rs, timeoutMs)[key{1, probelog.CaseSame, probelog.Decode}]
		if got := g.med().lower; got != tt.lower {
			t.Errorf("%d ok, %d timed out: lower %t, want %t", tt.ok, tt.timedOut, got, tt.lower)
		}
	}
}

func TestApart(t *testing.T) {
	exact := func(xs ...float64) []val {
		out := make([]val, len(xs))
		for i, x := range xs {
			out[i] = val{v: x}
		}
		return out
	}
	lower := func(xs ...float64) []val {
		out := exact(xs...)
		for i := range out {
			out[i].lower = true
		}
		return out
	}
	tests := []struct {
		name string
		a, b []val
		want outcome
	}{
		{"exact ranges apart", exact(5, 6), exact(3, 4), pass},
		{"exact ranges overlap", exact(3.5, 6), exact(3, 4), fail},
		{"lower bound above the other range", lower(7, 8), exact(3, 4), pass},
		{"lower bound under the other max: unknown, not a fail", lower(3.5, 8), exact(3, 4), inconclusive},
		{"lower bound under the other range: unknown, never apart below", lower(1, 2), exact(3, 4), inconclusive},
		{"both lower bounds", lower(7, 8), lower(3, 4), inconclusive},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := apart(tt.a, tt.b); got != tt.want {
				t.Errorf("got %s, want %s", got, tt.want)
			}
			if got := apart(tt.b, tt.a); got != tt.want {
				t.Errorf("swapped: got %s, want %s", got, tt.want)
			}
		})
	}
}

func TestVerdict0a(t *testing.T) {
	th := defaultThresholds()
	tests := []struct {
		name        string
		cross, same []float64
		want        outcome
	}{
		{"clear isolation", []float64{1.05, 1.1, 1.08}, []float64{1.6, 1.7, 1.5}, pass},
		{"cross below 1 from noise does not let a tiny same pass", []float64{0.98, 0.97, 0.99},
			[]float64{1.01, 1.02, 1.01}, fail},
		{"ranges overlap", []float64{1.1, 1.4, 1.2}, []float64{1.3, 1.6, 1.5}, fail},
		{"excess under ratio", []float64{1.15, 1.2, 1.18}, []float64{1.3, 1.35, 1.32}, fail},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := groupMeasured(run0a(tt.cross, tt.same), timeoutMs)
			_, got, err := verdict0a(g, rounds(g), th)
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("got %s, want %s", got, tt.want)
			}
		})
	}
}

func TestVerdict0aUsesEachRoundsOwnBaseline(t *testing.T) {
	// Round 2 runs twice as slow everywhere; per-round ratios stay identical.
	var rs []probelog.Request
	for r, scale := range map[int]float64{1: 1, 2: 2} {
		for _, class := range []string{probelog.Prefill, probelog.Decode} {
			rs = append(rs, reqs(r, probelog.CaseAlone, class, 100*scale, 5)...)
			rs = append(rs, reqs(r, probelog.CaseCross, class, 105*scale, 5)...)
			rs = append(rs, reqs(r, probelog.CaseSame, class, 160*scale, 5)...)
		}
	}
	g := groupMeasured(rs, timeoutMs)
	vs, got, err := verdict0a(g, rounds(g), defaultThresholds())
	if err != nil {
		t.Fatal(err)
	}
	if got != pass || vs[0].same[0] != vs[0].same[1] {
		t.Errorf("%s, same %v: want pass with equal ratios", got, vs[0].same)
	}
}

func TestTooManyInvalidIsNotMeasurable(t *testing.T) {
	rs := run0a([]float64{1.05}, []float64{1.6})
	for i := range rs[:2] { // 2 of 5 alone prefills: 60% valid, under 80%
		rs[i].Status = probelog.StatusTimeout
	}
	g := groupMeasured(rs, timeoutMs)
	if _, _, err := verdict0a(g, rounds(g), defaultThresholds()); err == nil {
		t.Error("want an error for a case under min-valid")
	}
}

func TestSameSetTimeoutsCountAsLowerBound(t *testing.T) {
	rs := dropCase(run0a([]float64{1.05}, []float64{1.6}), probelog.CaseSame, probelog.Decode)
	rs = append(rs, timeouts(1, probelog.CaseSame, probelog.Decode, 3)...) // stopped early: 3 > n/2
	g := groupMeasured(rs, timeoutMs)
	vs, got, err := verdict0a(g, rounds(g), defaultThresholds())
	if err != nil {
		t.Fatal(err)
	}
	if want := (val{600, true}); got != pass || vs[1].same[0] != want {
		t.Errorf("%s, decode same %v: want pass with %v", got, vs[1].same, want)
	}

	// The same timeouts in the cross case still make it unmeasurable.
	rs = append(dropCase(rs, probelog.CaseCross, probelog.Decode),
		timeouts(1, probelog.CaseCross, probelog.Decode, 5)...)
	g = groupMeasured(rs, timeoutMs)
	if _, _, err := verdict0a(g, rounds(g), defaultThresholds()); err == nil {
		t.Error("want an error for cross-set timeouts")
	}
}

func TestSameSetLowerBoundThatMissesIsInconclusive(t *testing.T) {
	// A timeout of 110 ms over a 100 ms alone median bounds same at >= 1.1, under the 1.2 floor.
	rs := dropCase(run0a([]float64{1.05}, []float64{1.6}), probelog.CaseSame, probelog.Decode)
	rs = append(rs, timeouts(1, probelog.CaseSame, probelog.Decode, 3)...)
	g := groupMeasured(rs, 110)
	_, got, err := verdict0a(g, rounds(g), defaultThresholds())
	if err != nil {
		t.Fatal(err)
	}
	if got != inconclusive {
		t.Errorf("got %s, want inconclusive", got)
	}
}

func TestVerdict0b(t *testing.T) {
	t.Run("cross total apart from d+d only", func(t *testing.T) {
		// p+p = 3.6..3.8, p+d = 3.65..3.75 overlaps it, d+d = 2.4..2.6 is apart.
		g := groupMeasured(run0b([]float64{1.8, 1.9, 1.85}, []float64{1.25, 1.3, 1.2},
			[]float64{2.4, 2.45, 2.5}, []float64{1.2, 1.3, 1.25}), timeoutMs)
		v, err := verdict0b(g, rounds(g), 0.8)
		if err != nil {
			t.Fatal(err)
		}
		if v.pdVsPP != fail || v.pdVsDD != pass || v.result != pass {
			t.Errorf("against p+p %s, d+d %s, result %s; want fail, pass, pass", v.pdVsPP, v.pdVsDD, v.result)
		}
	})
	t.Run("all totals alike", func(t *testing.T) {
		same := []float64{1.5, 1.6, 1.55}
		g := groupMeasured(run0b(same, same, same, same), timeoutMs)
		v, err := verdict0b(g, rounds(g), 0.8)
		if err != nil {
			t.Fatal(err)
		}
		if v.result != fail {
			t.Errorf("got %s, want fail", v.result)
		}
	})
}

// starved builds 0b rounds where every d|p decode times out after timeout ms, so s[d][p] is only
// known to be at least timeout/100.
func starved(rounds int) []probelog.Request {
	ones := make([]float64, rounds)
	pp := make([]float64, rounds)
	for i := range ones {
		ones[i], pp[i] = 1, 2+0.05*float64(i) // p+p = 4.0..4.2
	}
	var rs []probelog.Request
	for _, q := range run0b(pp, ones, ones, ones) {
		if q.Case != probelog.CaseDP {
			rs = append(rs, q)
		}
	}
	for r := 1; r <= rounds; r++ {
		rs = append(rs, timeouts(r, probelog.CaseDP, probelog.Decode, 3)...)
	}
	return rs
}

func TestVerdict0bLowerBoundAboveSameClassMaxPasses(t *testing.T) {
	// s[d][p] >= 600/100 = 6, so p+d >= 7 lies above p+p (max 4.2) and d+d (2).
	g := groupMeasured(starved(3), 600)
	v, err := verdict0b(g, rounds(g), 0.8)
	if err != nil {
		t.Fatal(err)
	}
	if !anyLower(v.pd) || v.pdVsPP != pass || v.pdVsDD != pass || v.result != pass {
		t.Errorf("p+d %v: against p+p %s, d+d %s, result %s; want lower bounds and pass",
			v.pd, v.pdVsPP, v.pdVsDD, v.result)
	}
}

func TestVerdict0bLowerBoundUnderSameClassMaxIsInconclusive(t *testing.T) {
	// s[d][p] >= 250/100 = 2.5, so p+d >= 3.5: under the p+p max of 4.2, unknown against it.
	// d+d stays at exactly 2, under p+d; that alone would pass, so remove it from the picture by
	// making d+d alike: dd = 1.75 gives 3.5, which a lower bound of 3.5 cannot clear either.
	var rs []probelog.Request
	for _, q := range starved(3) {
		if q.Case == probelog.CaseDD {
			q.WallMs = 175
		}
		rs = append(rs, q)
	}
	g := groupMeasured(rs, 250)
	v, err := verdict0b(g, rounds(g), 0.8)
	if err != nil {
		t.Fatal(err)
	}
	if v.pdVsPP != inconclusive || v.pdVsDD != inconclusive || v.result != inconclusive {
		t.Errorf("p+d %v: against p+p %s, d+d %s, result %s; want inconclusive throughout",
			v.pd, v.pdVsPP, v.pdVsDD, v.result)
	}
}

func TestReuseFlags(t *testing.T) {
	rs := reqs(1, probelog.CaseAlone, probelog.Prefill, 4000, 5)
	rs = append(rs, reqs(1, probelog.CaseSame, probelog.Prefill, 50, 1)...)
	rs = append(rs, reqs(1, probelog.CaseSame, probelog.Prefill, 4500, 3)...)
	if got := reuseFlags(rs, probelog.CaseAlone, 0.1); got != 1 {
		t.Errorf("got %d flagged, want 1", got)
	}
}
