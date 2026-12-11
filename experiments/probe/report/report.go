// Per-round medians, slowdowns and the pass criteria of experiments 0a and 0b.
// Every slowdown divides by the baseline of the same round, so drift between rounds stays out.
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
	lat, prompt, eval            []float64 // valid requests only
}

// measurable reports whether enough of the group's requests are valid to use its median.
func (g *group) measurable(minValid float64) bool {
	return g != nil && g.attempted > 0 && float64(len(g.lat)) >= minValid*float64(g.attempted)
}

// groupMeasured sorts measured requests into groups; warm-up and background lines are skipped.
// A timeout in the 0a same-set case counts as a latency of timeoutMs, a lower bound: there a
// timeout is the absence of isolation, not a broken request. Elsewhere it counts against the case.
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
			if q.Case == probelog.CaseSame && timeoutMs > 0 {
				g.lat = append(g.lat, timeoutMs)
			}
		case !q.Valid():
			g.invalid++
		default:
			g.lat = append(g.lat, q.LatencyMs())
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

// slowdowns returns, per round, the median latency of class in cas over its median in base.
func slowdowns(groups map[key]*group, rs []int, cas, base, class string, minValid float64) ([]float64, error) {
	out := make([]float64, 0, len(rs))
	for _, r := range rs {
		for _, c := range []string{cas, base} {
			if !groups[key{r, c, class}].measurable(minValid) {
				return nil, fmt.Errorf("round %d case %s class %s has too few valid requests", r, c, class)
			}
		}
		out = append(out, median(groups[key{r, cas, class}].lat)/median(groups[key{r, base, class}].lat))
	}
	return out, nil
}

type verdictClass0a struct {
	class       string
	cross, same []float64
	pass        bool
}

// verdict0a applies the 0a criterion to each class; 0a passes only if both classes pass.
// A class passes when its lowest same-set slowdown reaches the floor, lies above every cross-set
// slowdown, and its excess over 1 is at least ratio times the highest cross-set excess.
func verdict0a(groups map[key]*group, rs []int, th thresholds) ([]verdictClass0a, bool, error) {
	var out []verdictClass0a
	all := true
	for _, class := range []string{probelog.Prefill, probelog.Decode} {
		cross, err := slowdowns(groups, rs, probelog.CaseCross, probelog.CaseAlone, class, th.minValid)
		if err != nil {
			return nil, false, err
		}
		same, err := slowdowns(groups, rs, probelog.CaseSame, probelog.CaseAlone, class, th.minValid)
		if err != nil {
			return nil, false, err
		}
		minSame, maxCross := slices.Min(same), slices.Max(cross)
		pass := minSame >= th.sameFloor && minSame > maxCross && minSame-1 >= th.ratio*(maxCross-1)
		out = append(out, verdictClass0a{class: class, cross: cross, same: same, pass: pass})
		all = all && pass
	}
	return out, all, nil
}

type verdictResult0b struct {
	spp, spd, sdp, sdd []float64 // s[a][b]: a measured next to b, per round
	pp, pd, dd         []float64 // pair totals per round (design §5)
	pdVsPP, pdVsDD     bool      // p+d range apart from that same-class range
}

// verdict0b computes the four entries and three pair totals per round. 0b passes when the p+d
// range over rounds does not overlap the p+p range or the d+d range.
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
		v.pp = append(v.pp, 2*v.spp[i])
		v.pd = append(v.pd, v.spd[i]+v.sdp[i])
		v.dd = append(v.dd, 2*v.sdd[i])
	}
	v.pdVsPP = apart(v.pd, v.pp)
	v.pdVsDD = apart(v.pd, v.dd)
	return v, nil
}

// apart reports whether the min–max ranges of a and b do not overlap.
func apart(a, b []float64) bool {
	return slices.Max(a) < slices.Min(b) || slices.Max(b) < slices.Min(a)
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
