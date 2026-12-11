// Per-round medians, slowdowns and the pass criteria of experiments 0a and 0b.
// Every slowdown divides by the baseline of the same round, so drift between rounds stays out.
// Latency is wall-clock at the runner; a value may be only a lower bound (see val).
package main

import (
	"cmp"
	"fmt"
	"math"
	"slices"

	"github.com/nnviet06/worker-pool-control-plane/experiments/probe/probelog"
)

// thresholds are the pass settings; their values are chosen before measuring, not derived.
type thresholds struct {
	minValid  float64
	sameFloor float64
	ratio     float64
	reuseFrac float64
}

func defaultThresholds() thresholds {
	return thresholds{minValid: 0.8, sameFloor: 1.2, ratio: 2, reuseFrac: 0.1}
}

type key struct {
	round      int
	cas, class string
}

// group holds the measured requests of one round, case and class.
type group struct {
	attempted, timeouts, invalid int
	bounded                      int       // timeouts entered in lat as the timeout itself
	lat, prompt, eval            []float64 // lat: wall-clock; prompt, eval: Ollama, diagnosis only
}

// val is a median, slowdown or pair total. When lower is set the true value is at least v: it
// came from a median that timeouts reach, so it must never be read as an exact number.
type val struct {
	v     float64
	lower bool
}

// med returns the median of lat, marked lower when a timeout entry sits at a median position.
func (g *group) med() val {
	n, k := len(g.lat), g.bounded
	lower := k >= (n+1)/2
	if n%2 == 0 {
		lower = k >= n/2
	}
	return val{median(g.lat), lower && k > 0}
}

// measurable reports whether enough of the group's requests are valid to use its median.
func (g *group) measurable(minValid float64) bool {
	return g != nil && g.attempted > 0 && float64(len(g.lat)) >= minValid*float64(g.attempted)
}

// groupMeasured sorts measured requests into groups; warm-up and background lines are skipped.
// In a bounded case (probelog.Bounded) a timeout counts as a latency of timeoutMs, a lower bound:
// there it is extreme contention, not a broken request. Elsewhere it counts against the case.
func groupMeasured(reqs []probelog.Request, timeoutMs float64) map[key]*group {
	groups := map[key]*group{}
	for _, q := range reqs {
		if q.Role != probelog.RoleMeasured {
			continue
		}
		k := key{q.Round, q.Case, q.Class}
		g := groups[k]
		if g == nil {
			g = &group{}
			groups[k] = g
		}
		g.attempted++
		switch {
		case q.Status == probelog.StatusTimeout:
			g.timeouts++
			if probelog.Bounded(q.Case) && timeoutMs > 0 {
				g.lat = append(g.lat, timeoutMs)
				g.bounded++
			}
		case !q.Valid():
			g.invalid++
		default:
			g.lat = append(g.lat, q.WallMs)
			g.prompt = append(g.prompt, q.PromptMs)
			g.eval = append(g.eval, q.EvalMs)
		}
	}
	return groups
}

func median(xs []float64) float64 {
	if len(xs) == 0 {
		return math.NaN()
	}
	s := slices.Clone(xs)
	slices.Sort(s)
	n := len(s)
	if n%2 == 1 {
		return s[n/2]
	}
	return (s[n/2-1] + s[n/2]) / 2
}

func keysOf(groups map[key]*group) []key {
	ks := make([]key, 0, len(groups))
	for k := range groups {
		ks = append(ks, k)
	}
	return ks
}

// sortedKeys orders by round, then case as listed in order, then class.
func sortedKeys(groups map[key]*group, order []string) []key {
	ks := keysOf(groups)
	slices.SortFunc(ks, func(a, b key) int {
		return cmp.Or(cmp.Compare(a.round, b.round),
			cmp.Compare(slices.Index(order, a.cas), slices.Index(order, b.cas)),
			cmp.Compare(a.cas, b.cas), cmp.Compare(a.class, b.class))
	})
	return ks
}

func rounds(groups map[key]*group) []int {
	var rs []int
	for k := range groups {
		if !slices.Contains(rs, k.round) {
			rs = append(rs, k.round)
		}
	}
	slices.Sort(rs)
	return rs
}

// slowdowns returns, per round, the median latency of class in cas over its median in base. The
// base cases run alone and are never bounded, so a ratio is a lower bound exactly when cas is.
func slowdowns(groups map[key]*group, rs []int, cas, base, class string, minValid float64) ([]val, error) {
	out := make([]val, 0, len(rs))
	for _, r := range rs {
		for _, c := range []string{cas, base} {
			if !groups[key{r, c, class}].measurable(minValid) {
				return nil, fmt.Errorf("round %d case %s class %s has too few valid requests", r, c, class)
			}
		}
		num, den := groups[key{r, cas, class}].med(), groups[key{r, base, class}].med()
		out = append(out, val{num.v / den.v, num.lower})
	}
	return out, nil
}

// outcome of a verdict or of comparing two ranges.
type outcome string

const (
	pass         outcome = "pass"
	fail         outcome = "fail"
	inconclusive outcome = "inconclusive"
)

func minOf(xs []val) float64 { return slices.Min(values(xs)) }
func maxOf(xs []val) float64 { return slices.Max(values(xs)) }
func anyLower(xs []val) bool { return slices.ContainsFunc(xs, func(x val) bool { return x.lower }) }

func values(xs []val) []float64 {
	out := make([]float64, len(xs))
	for i, x := range xs {
		out[i] = x.v
	}
	return out
}

// apart compares the min–max ranges of a and b over rounds: pass when they are apart, fail when
// they overlap, inconclusive when a lower bound is involved and does not settle it. A range with
// lower bounds can only be shown to lie above the other, and never when both have them.
func apart(a, b []val) outcome {
	la, lb := anyLower(a), anyLower(b)
	switch {
	case !la && !lb:
		if maxOf(a) < minOf(b) || maxOf(b) < minOf(a) {
			return pass
		}
		return fail
	case la && !lb && minOf(a) > maxOf(b), lb && !la && minOf(b) > maxOf(a):
		return pass
	}
	return inconclusive
}

type verdictClass0a struct {
	class       string
	cross, same []val
	result      outcome
}

// verdict0a applies the 0a criterion to each class. A class passes when its lowest same-set
// slowdown reaches the floor, lies above every cross-set slowdown, and its excess over 1 is at
// least ratio times the highest cross-set excess. Each condition only gets easier as same grows,
// so lower bounds that meet it pass; lower bounds that miss it are inconclusive, not a fail.
// 0a passes when both classes pass and fails when either fails.
func verdict0a(groups map[key]*group, rs []int, th thresholds) ([]verdictClass0a, outcome, error) {
	var out []verdictClass0a
	results := map[outcome]bool{}
	for _, class := range []string{probelog.Prefill, probelog.Decode} {
		cross, err := slowdowns(groups, rs, probelog.CaseCross, probelog.CaseAlone, class, th.minValid)
		if err != nil {
			return nil, inconclusive, err
		}
		same, err := slowdowns(groups, rs, probelog.CaseSame, probelog.CaseAlone, class, th.minValid)
		if err != nil {
			return nil, inconclusive, err
		}
		minSame, maxCross := minOf(same), maxOf(cross)
		r := fail
		switch {
		case minSame >= th.sameFloor && minSame > maxCross && minSame-1 >= th.ratio*(maxCross-1):
			r = pass
		case anyLower(same):
			r = inconclusive
		}
		out = append(out, verdictClass0a{class: class, cross: cross, same: same, result: r})
		results[r] = true
	}
	switch {
	case results[fail]:
		return out, fail, nil
	case results[inconclusive]:
		return out, inconclusive, nil
	}
	return out, pass, nil
}

type verdictResult0b struct {
	spp, spd, sdp, sdd []val   // s[a][b]: a measured next to b, per round
	pp, pd, dd         []val   // pair totals per round (design §5)
	pdVsPP, pdVsDD     outcome // p+d range against that same-class range
	result             outcome
}

// add sums two values; the sum is a lower bound when either part is.
func add(a, b val) val { return val{a.v + b.v, a.lower || b.lower} }

// verdict0b computes the four entries and three pair totals per round. 0b passes when the p+d
// range is apart from the p+p range or from the d+d range, fails when it overlaps both, and is
// inconclusive otherwise.
func verdict0b(groups map[key]*group, rs []int, minValid float64) (verdictResult0b, error) {
	var v verdictResult0b
	var err error
	p, d := probelog.Prefill, probelog.Decode
	if v.spp, err = slowdowns(groups, rs, probelog.CasePP, probelog.CaseP, p, minValid); err != nil {
		return v, err
	}
	if v.spd, err = slowdowns(groups, rs, probelog.CasePD, probelog.CaseP, p, minValid); err != nil {
		return v, err
	}
	if v.sdp, err = slowdowns(groups, rs, probelog.CaseDP, probelog.CaseD, d, minValid); err != nil {
		return v, err
	}
	if v.sdd, err = slowdowns(groups, rs, probelog.CaseDD, probelog.CaseD, d, minValid); err != nil {
		return v, err
	}
	for i := range rs {
		v.pp = append(v.pp, add(v.spp[i], v.spp[i]))
		v.pd = append(v.pd, add(v.spd[i], v.sdp[i]))
		v.dd = append(v.dd, add(v.sdd[i], v.sdd[i]))
	}
	v.pdVsPP, v.pdVsDD = apart(v.pd, v.pp), apart(v.pd, v.dd)
	switch {
	case v.pdVsPP == pass || v.pdVsDD == pass:
		v.result = pass
	case v.pdVsPP == fail && v.pdVsDD == fail:
		v.result = fail
	default:
		v.result = inconclusive
	}
	return v, nil
}

// reuseFlags counts valid measured prefills whose prompt time is below frac of the median prompt
// time of prefill in the base case of the same round: a sign the prompt prefix was reused.
func reuseFlags(reqs []probelog.Request, base string, frac float64) int {
	baseline := map[int][]float64{}
	for _, q := range reqs {
		if q.Role == probelog.RoleMeasured && q.Class == probelog.Prefill && q.Case == base && q.Valid() {
			baseline[q.Round] = append(baseline[q.Round], q.PromptMs)
		}
	}
	n := 0
	for _, q := range reqs {
		b, ok := baseline[q.Round]
		if ok && q.Role == probelog.RoleMeasured && q.Class == probelog.Prefill && q.Valid() &&
			q.PromptMs < frac*median(b) {
			n++
		}
	}
	return n
}
