package calibrate

import (
	"fmt"
	"io"
	"slices"
	"strings"
)

// WriteReport prints the run settings, per-round values with their spread, and the outcome.
func WriteReport(w io.Writer, cfg Config, res Result) {
	fmt.Fprintf(w, "calibrate: classes %s, %d rounds of %d requests, background busy %.2f, timeout %s\n",
		strings.Join(cfg.Classes, ","), cfg.Rounds, cfg.N, cfg.Busy, cfg.Timeout)
	fmt.Fprintf(w, "idle check: a ping under %s before each case; worker CPU is not checked\n", cfg.PingMax)
	fmt.Fprintf(w, "latency is wall clock at calibrate; worker timings are kept for diagnosis only\n\n")

	fmt.Fprintln(w, "alone median, ms per round")
	for _, a := range cfg.Classes {
		fmt.Fprintf(w, "  %-12s %s\n", a, list(res.Alone[a], "%.0f"))
	}

	fmt.Fprintln(w, "\nslowdown[running][measured]: measured median next to running over alone, per round")
	for _, running := range cfg.Classes {
		for _, measured := range cfg.Classes {
			p := Pair{running, measured}
			fmt.Fprintf(w, "  %s next to %s  s[%s][%s] %s  median %.2f  range %s  busy %s\n",
				measured, running, running, measured, list(res.Ratio[p], "%.2f"),
				median(res.Ratio[p]), spread(res.Ratio[p]), list(res.Busy[p], "%.2f"))
		}
	}

	fmt.Fprintln(w, "\npair totals per round, s[a][b] + s[b][a]")
	for i, a := range cfg.Classes {
		for _, b := range cfg.Classes[i:] {
			totals := pairTotals(res, a, b)
			fmt.Fprintf(w, "  %s+%s  %s  range %s\n", a, b, list(totals, "%.2f"), spread(totals))
		}
	}

	fmt.Fprintf(w, "\ninvalid requests %d, timeouts %d (counted at the timeout), prompt reuse flags %d\n",
		res.Invalid, res.Timeouts, res.Reuse)
	if len(res.Fail) > 0 {
		fmt.Fprintln(w, "result: FAIL, no table written")
		for _, f := range res.Fail {
			fmt.Fprintln(w, "  "+f)
		}
		return
	}
	fmt.Fprintln(w, "result: pass")
}

// pairTotals returns s[a][b] + s[b][a] for each round both cells have.
func pairTotals(res Result, a, b string) []float64 {
	ab, ba := res.Ratio[Pair{a, b}], res.Ratio[Pair{b, a}]
	out := make([]float64, min(len(ab), len(ba)))
	for i := range out {
		out[i] = ab[i] + ba[i]
	}
	return out
}

func list(v []float64, format string) string {
	parts := make([]string, len(v))
	for i, x := range v {
		parts[i] = fmt.Sprintf(format, x)
	}
	return strings.Join(parts, " ")
}

func spread(v []float64) string {
	if len(v) == 0 {
		return "-"
	}
	return fmt.Sprintf("%.2f–%.2f", slices.Min(v), slices.Max(v))
}
