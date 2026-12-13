package calibrate

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/nnviet06/worker-pool-control-plane/internal/picker/slowdown"
)

// minValid is the share of valid measured requests a case needs, as in experiment 0.
const minValid = 0.8

// reuseShare flags a prompt time under this share of the round's alone median as likely reused.
const reuseShare = 0.1

// Pair names a table cell: Running is the background class, Measured the class slowed by it.
type Pair struct{ Running, Measured string }

// Result holds the per-round ratios of a run and the table when every case passed.
type Result struct {
	Classes  []string
	Rounds   []int
	Ratio    map[Pair][]float64            // per round: measured median next to Running over alone
	Busy     map[Pair][]float64            // per round: share of time the background slot was busy
	Phases   map[string]map[Pair][]float64 // per worker-reported phase, diagnosis only
	Alone    map[string][]float64          // per round: alone median wall time in ms
	Invalid  int
	Timeouts int // entered in medians as the timeout itself, as in experiment 0
	Reuse    int
	Fail     []string // why no table was written; empty when it was
	Table    *slowdown.Table
}

// Analyze turns measured cases into per-round ratios and, if nothing failed, a slowdown table.
func Analyze(cfg Config, cases []Case) Result {
	res := Result{
		Classes: cfg.Classes,
		Ratio:   map[Pair][]float64{},
		Busy:    map[Pair][]float64{},
		Phases:  map[string]map[Pair][]float64{},
		Alone:   map[string][]float64{},
	}
	byRound := map[int]map[Pair]Case{} // alone cases use Running ""
	for _, c := range cases {
		if byRound[c.Round] == nil {
			byRound[c.Round] = map[Pair]Case{}
			res.Rounds = append(res.Rounds, c.Round)
		}
		byRound[c.Round][Pair{c.Background, c.Measured}] = c
	}
	slices.Sort(res.Rounds)
	capMs := ms(cfg.Timeout)
	for _, round := range res.Rounds {
		got := byRound[round]
		for _, a := range cfg.Classes {
			alone, ok := got[Pair{"", a}]
			if !ok {
				res.Fail = append(res.Fail, fmt.Sprintf("round %d: no alone case for %s", round, a))
				continue
			}
			res.check(alone)
			base := median(walls(alone, capMs))
			res.Alone[a] = append(res.Alone[a], base)
			basePrompt := median(prompts(alone))
			res.countReuse(alone, basePrompt)
			for _, b := range cfg.Classes {
				p := Pair{b, a}
				c, ok := got[p]
				if !ok {
					res.Fail = append(res.Fail, fmt.Sprintf("round %d: no case for %s next to %s", round, a, b))
					continue
				}
				res.check(c)
				res.countReuse(c, basePrompt)
				res.Ratio[p] = append(res.Ratio[p], median(walls(c, capMs))/base)
				res.Busy[p] = append(res.Busy[p], c.Busy)
				for phase, v := range phaseRatios(alone, c) {
					if res.Phases[phase] == nil {
						res.Phases[phase] = map[Pair][]float64{}
					}
					res.Phases[phase][p] = append(res.Phases[phase][p], v)
				}
			}
		}
	}
	if len(res.Fail) == 0 {
		res.Table, res.Fail = buildTable(cfg, res)
	}
	return res
}

// check fails a case with too few usable requests, timeouts at the median position (a lower
// bound only), or any timeout alone.
func (res *Result) check(c Case) {
	valid, timeouts := 0, 0
	for _, q := range c.Requests {
		switch {
		case q.Status == StatusTimeout:
			timeouts++
		case q.Status == StatusOK && q.Invalid == "":
			valid++
		default:
			res.Invalid++
		}
	}
	res.Timeouts += timeouts
	if c.Background == "" && timeouts > 0 {
		res.Fail = append(res.Fail, fmt.Sprintf("round %d: %s timed out, which a request alone never should", c.Round, label(c)))
		return
	}
	used := valid + timeouts
	if float64(used) < minValid*float64(len(c.Requests)) {
		res.Fail = append(res.Fail, fmt.Sprintf("round %d: %s has %d of %d usable requests", c.Round, label(c), used, len(c.Requests)))
		return
	}
	if timeouts > 0 && timeouts >= (used+1)/2 {
		res.Fail = append(res.Fail, fmt.Sprintf("round %d: %s has %d timeouts in %d, so the median is only a lower bound", c.Round, label(c), timeouts, used))
	}
}

// countReuse counts measured requests whose prompt time is far under the alone median.
func (res *Result) countReuse(c Case, basePrompt float64) {
	if basePrompt <= 0 {
		return
	}
	for _, q := range c.Requests {
		if q.Status == StatusOK && q.PromptMs > 0 && q.PromptMs < reuseShare*basePrompt {
			res.Reuse++
		}
	}
}

// buildTable puts the median over rounds of each pair into slowdown[running][measured] (design §5).
func buildTable(cfg Config, res Result) (*slowdown.Table, []string) {
	n := len(cfg.Classes)
	cells := func(get func(Pair) []float64) [][]float64 {
		m := make([][]float64, n)
		for i, running := range cfg.Classes {
			m[i] = make([]float64, n)
			for j, measured := range cfg.Classes {
				m[i][j] = median(get(Pair{running, measured}))
			}
		}
		return m
	}
	t := slowdown.Table{
		Classes:  cfg.Classes,
		Slowdown: cells(func(p Pair) []float64 { return res.Ratio[p] }),
		Source:   slowdown.SourceCalibrate,
		Mix:      map[string]float64{},
		Load:     cfg.Busy,
	}
	for _, cl := range cfg.Classes {
		t.Mix[cl] = 1 / float64(n)
	}
	for phase, ratios := range res.Phases {
		if len(ratios) == n*n {
			if t.Phases == nil {
				t.Phases = map[string][][]float64{}
			}
			t.Phases[phase] = cells(func(p Pair) []float64 { return ratios[p] })
		}
	}
	raw, err := json.Marshal(t)
	if err != nil {
		return nil, []string{err.Error()}
	}
	checked, err := slowdown.Parse(bytes.NewReader(raw))
	if err != nil {
		return nil, []string{err.Error()}
	}
	return checked, nil
}

// phaseRatios returns, per reported phase, the median in c over the median alone.
func phaseRatios(alone, c Case) map[string]float64 {
	out := map[string]float64{}
	for phase := range firstTimings(alone) {
		a, b := median(timing(alone, phase)), median(timing(c, phase))
		if a > 0 && b > 0 {
			out[phase] = b / a
		}
	}
	return out
}

func label(c Case) string {
	if c.Background == "" {
		return c.Measured + " alone"
	}
	return c.Measured + " next to " + c.Background
}

func valid(c Case) []Record {
	var out []Record
	for _, q := range c.Requests {
		if q.Status == StatusOK && q.Invalid == "" {
			out = append(out, q)
		}
	}
	return out
}

// walls returns the wall times of valid requests, with each timeout entered as capMs.
func walls(c Case, capMs float64) []float64 {
	var out []float64
	for _, q := range c.Requests {
		switch {
		case q.Status == StatusTimeout:
			out = append(out, capMs)
		case q.Status == StatusOK && q.Invalid == "":
			out = append(out, q.WallMs)
		}
	}
	return out
}

func prompts(c Case) []float64 {
	var out []float64
	for _, q := range valid(c) {
		if q.PromptMs > 0 {
			out = append(out, q.PromptMs)
		}
	}
	return out
}

func timing(c Case, phase string) []float64 {
	var out []float64
	for _, q := range valid(c) {
		if v, ok := q.TimingsMs[phase]; ok {
			out = append(out, float64(v))
		}
	}
	return out
}

func firstTimings(c Case) map[string]int64 {
	for _, q := range valid(c) {
		if len(q.TimingsMs) > 0 {
			return q.TimingsMs
		}
	}
	return nil
}

// median returns the middle value, or 0 for no values.
func median(v []float64) float64 {
	if len(v) == 0 {
		return 0
	}
	s := slices.Clone(v)
	slices.Sort(s)
	if len(s)%2 == 1 {
		return s[len(s)/2]
	}
	return (s[len(s)/2-1] + s[len(s)/2]) / 2
}
