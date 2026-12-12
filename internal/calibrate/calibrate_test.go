package calibrate

import (
	"math"
	"testing"
	"time"
)

func TestGapMeanMatchesBusyShare(t *testing.T) {
	if g := gap(time.Second, 1); g != 0 {
		t.Fatalf("gap at busy 1 = %v, want 0", g)
	}
	const n = 20000
	var sum time.Duration
	for range n {
		sum += gap(time.Second, 0.8)
	}
	if mean := sum / n; math.Abs(float64(mean-250*time.Millisecond)) > float64(15*time.Millisecond) {
		t.Fatalf("mean gap %v, want about 250ms", mean)
	}
}

func TestBusyShare(t *testing.T) {
	t0 := time.Unix(0, 0)
	at := func(s float64) time.Time { return t0.Add(time.Duration(s * float64(time.Second))) }
	intervals := [][2]time.Time{{at(-1), at(2)}, {at(3), at(4)}, {at(9), at(12)}}
	if got := busyShare(intervals, at(0), at(10)); math.Abs(got-0.4) > 1e-9 {
		t.Fatalf("busy share %v, want 0.4", got)
	}
}

func TestMedian(t *testing.T) {
	for _, c := range []struct {
		in   []float64
		want float64
	}{{nil, 0}, {[]float64{3}, 3}, {[]float64{5, 1, 3}, 3}, {[]float64{4, 1, 3, 2}, 2.5}} {
		if got := median(c.in); got != c.want {
			t.Errorf("median(%v) = %v, want %v", c.in, got, c.want)
		}
	}
}

func TestConfigCheck(t *testing.T) {
	good := Config{
		Classes: []string{"p"}, Payloads: map[string][]byte{"p": []byte(Nonce)}, Ping: []byte("x"),
		Rounds: 1, N: 1, Busy: 0.8, Timeout: time.Second, PingMax: time.Second,
	}
	if err := good.Check(); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*Config){
		"no classes":    func(c *Config) { c.Classes = nil },
		"zero rounds":   func(c *Config) { c.Rounds = 0 },
		"busy zero":     func(c *Config) { c.Busy = 0 },
		"busy above 1":  func(c *Config) { c.Busy = 1.1 },
		"no ping":       func(c *Config) { c.Ping = nil },
		"no nonce":      func(c *Config) { c.Payloads = map[string][]byte{"p": []byte("x")} },
		"no timeout":    func(c *Config) { c.Timeout = 0 },
		"negative lead": func(c *Config) { c.LeadIn = -1 },
	} {
		c := good
		edit(&c)
		if c.Check() == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestCheckGeneratedTokens(t *testing.T) {
	r := &runner{numPredict: map[string]int{"decode": 200, "free": 0}}
	n := func(v int) *int { return &v }
	for _, c := range []struct {
		class string
		eval  *int
		bad   bool
	}{
		{"decode", n(200), false},
		{"decode", n(150), true},
		{"decode", nil, false}, // worker reports no count
		{"free", n(7), false},  // template sets no count
	} {
		if got := r.check(c.class, Record{EvalCount: c.eval}) != ""; got != c.bad {
			t.Errorf("%s with %v: invalid %v, want %v", c.class, c.eval, got, c.bad)
		}
	}
}

func TestNumPredict(t *testing.T) {
	if got := numPredict([]byte(`{"prompt": "[{{nonce}}] hi", "options": {"num_predict": 200}}`)); got != 200 {
		t.Fatalf("numPredict = %d, want 200", got)
	}
	if got := numPredict([]byte(`not json {{nonce}}`)); got != 0 {
		t.Fatalf("numPredict = %d, want 0", got)
	}
}

// requests returns n valid measured requests of wall ms each.
func requests(n int, wall float64) []Record {
	out := make([]Record, n)
	for i := range out {
		out[i] = Record{Role: RoleMeasured, Status: StatusOK, WallMs: wall}
	}
	return out
}

func cfgPD() Config {
	return Config{Classes: []string{"p", "d"}, Busy: 0.8, Timeout: 10 * time.Second}
}

// casesPD builds one round where p alone takes 100ms and d alone 200ms, with known pair times.
func casesPD(round int) []Case {
	return []Case{
		{Round: round, Measured: "p", Requests: requests(5, 100)},
		{Round: round, Measured: "d", Requests: requests(5, 200)},
		{Round: round, Measured: "p", Background: "p", Requests: requests(5, 150)}, // s[p][p] = 1.5
		{Round: round, Measured: "d", Background: "p", Requests: requests(5, 600)}, // s[p][d] = 3
		{Round: round, Measured: "p", Background: "d", Requests: requests(5, 120)}, // s[d][p] = 1.2
		{Round: round, Measured: "d", Background: "d", Requests: requests(5, 400)}, // s[d][d] = 2
	}
}

func TestAnalyzeWritesRunningRowMeasuredColumn(t *testing.T) {
	res := Analyze(cfgPD(), append(casesPD(1), casesPD(2)...))
	if len(res.Fail) > 0 {
		t.Fatal(res.Fail)
	}
	tb := res.Table
	want := [][]float64{{1.5, 3}, {1.2, 2}}
	for i := range want {
		for j := range want[i] {
			if math.Abs(tb.Slowdown[i][j]-want[i][j]) > 1e-9 {
				t.Errorf("slowdown[%s][%s] = %v, want %v", tb.Classes[i], tb.Classes[j], tb.Slowdown[i][j], want[i][j])
			}
		}
	}
	if got := tb.Ratio("p", "d"); math.Abs(got-3) > 1e-9 {
		t.Errorf("Ratio(running p, incoming d) = %v, want 3: d measured next to p", got)
	}
	if tb.Source != "calibrate" || tb.Load != 0.8 || tb.Mix["p"] != 0.5 {
		t.Errorf("table source %s, load %v, mix %v", tb.Source, tb.Load, tb.Mix)
	}
}

func TestAnalyzeCountsTimeoutsAtTheTimeout(t *testing.T) {
	cases := casesPD(1)
	q := cases[3].Requests // d next to p; d alone takes 200ms
	q[0].WallMs, q[1].WallMs, q[2].WallMs = 400, 500, 600
	q[3].Status, q[4].Status = StatusTimeout, StatusTimeout
	res := Analyze(cfgPD(), cases)
	if len(res.Fail) > 0 || res.Timeouts != 2 {
		t.Fatalf("fail %v, timeouts %d; want a table with 2 timeouts", res.Fail, res.Timeouts)
	}
	// Valid requests alone would give a median of 500ms; with the timeouts it is 600ms.
	if got := res.Table.Ratio("p", "d"); math.Abs(got-3) > 1e-9 {
		t.Errorf("Ratio(p, d) = %v, want 3", got)
	}
}

func TestAnalyzeFailsWithoutTable(t *testing.T) {
	timedOut := casesPD(1)
	for i := range 3 {
		timedOut[3].Requests[i].Status = StatusTimeout
	}
	timedOutEven := casesPD(1)
	timedOutEven[3].Requests = timedOutEven[3].Requests[:4]
	for i := range 2 {
		timedOutEven[3].Requests[i].Status = StatusTimeout
	}
	aloneTimedOut := casesPD(1)
	aloneTimedOut[1].Requests[0].Status = StatusTimeout
	tooFewValid := casesPD(1)
	for i := range 2 {
		tooFewValid[2].Requests[i].Invalid = "generated 1 tokens, want 200"
	}
	missing := casesPD(1)[:5]
	for name, cases := range map[string][]Case{
		"timeouts at the median": timedOut, "timeouts at the even median": timedOutEven,
		"timeout alone": aloneTimedOut, "too few valid": tooFewValid, "missing case": missing,
	} {
		res := Analyze(cfgPD(), cases)
		if len(res.Fail) == 0 || res.Table != nil {
			t.Errorf("%s: fail %v, table %v; want a failure and no table", name, res.Fail, res.Table)
		}
	}
}

func TestAnalyzeCountsPromptReuse(t *testing.T) {
	cases := casesPD(1)
	for i := range cases {
		for j := range cases[i].Requests {
			cases[i].Requests[j].PromptMs = 4000
		}
	}
	cases[2].Requests[0].PromptMs = 40 // p next to p, far under the p alone median
	if res := Analyze(cfgPD(), cases); res.Reuse != 1 {
		t.Fatalf("reuse flags %d, want 1", res.Reuse)
	}
}
