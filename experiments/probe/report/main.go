// Command report reads one experiment 0 JSONL file and prints per-round medians, paging, the
// per-round slowdowns and the verdict against the pass criteria in design §8.
//
//	go run ./experiments/probe/report -in 0a.jsonl
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"text/tabwriter"
	"time"

	"github.com/nnviet06/worker-pool-control-plane/experiments/probe/probelog"
)

func main() {
	in := flag.String("in", "", "JSONL file written by experiments/probe/run")
	th := defaultThresholds()
	flag.Float64Var(&th.minValid, "min-valid", th.minValid, "share of valid measured requests a case needs")
	flag.Float64Var(&th.sameFloor, "same-floor", th.sameFloor, "0a: lowest same-set slowdown that can pass")
	flag.Float64Var(&th.ratio, "ratio", th.ratio, "0a: same-set excess over cross-set excess")
	flag.Float64Var(&th.reuseFrac, "reuse-frac", th.reuseFrac,
		"flag a prefill whose prompt time is below this share of the round's alone median")
	flag.Parse()
	if err := runMain(*in, th, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "report:", err)
		os.Exit(1)
	}
}

func runMain(in string, th thresholds, w io.Writer) error {
	if in == "" {
		return fmt.Errorf("-in is required")
	}
	f, err := os.Open(in)
	if err != nil {
		return err
	}
	defer f.Close()
	run, reqs, cases, err := load(f)
	if err != nil {
		return err
	}
	timeout, err := time.ParseDuration(run.Timeout)
	if err != nil {
		return fmt.Errorf("run line timeout %q: %w", run.Timeout, err)
	}
	groups := groupMeasured(reqs, float64(timeout)/float64(time.Millisecond))
	order := caseOrder(run.Exp)
	fmt.Fprintf(w, "exp %s, model %s, %d rounds\n\n", run.Exp, run.Model, run.Rounds)
	printGroups(w, groups, order)
	printCases(w, cases, order)

	base := probelog.CaseAlone
	if run.Exp == "0b" {
		base = probelog.CaseP
	}
	fmt.Fprintf(w, "prefill requests flagged for prompt reuse: %d\n\n", reuseFlags(reqs, base, th.reuseFrac))

	rs := rounds(groups)
	switch run.Exp {
	case "0a":
		if !hasCases(groups, probelog.CaseAlone, probelog.CaseCross, probelog.CaseSame) {
			fmt.Fprintln(w, "verdict: none, run lacks a case of 0a")
			return nil
		}
		vs, result, err := verdict0a(groups, rs, th)
		if err != nil {
			fmt.Fprintln(w, "verdict: not measurable,", err)
			return nil
		}
		for _, v := range vs {
			fmt.Fprintf(w, "%s: cross %s, same %s, %s\n", v.class, fmtRatios(v.cross), fmtRatios(v.same), v.result)
		}
		fmt.Fprintf(w, "verdict 0a: %s\n", result)
	case "0b":
		if !hasCases(groups, probelog.CaseP, probelog.CaseD, probelog.CasePP, probelog.CasePD,
			probelog.CaseDP, probelog.CaseDD) {
			fmt.Fprintln(w, "verdict: none, run lacks a case of 0b")
			return nil
		}
		v, err := verdict0b(groups, rs, th.minValid)
		if err != nil {
			fmt.Fprintln(w, "verdict: not measurable,", err)
			return nil
		}
		fmt.Fprintf(w, "s[p][p] %s\ns[p][d] %s\ns[d][p] %s\ns[d][d] %s\n",
			fmtRatios(v.spp), fmtRatios(v.spd), fmtRatios(v.sdp), fmtRatios(v.sdd))
		fmt.Fprintf(w, "p+p %s\np+d %s\nd+d %s\n", fmtRatios(v.pp), fmtRatios(v.pd), fmtRatios(v.dd))
		fmt.Fprintf(w, "p+d against p+p: %s, against d+d: %s\n", v.pdVsPP, v.pdVsDD)
		fmt.Fprintf(w, "verdict 0b: %s\n", v.result)
	}
	return nil
}

// load splits a run file into its run line, request lines and case lines.
func load(r io.Reader) (probelog.Run, []probelog.Request, []probelog.Case, error) {
	var (
		run   probelog.Run
		reqs  []probelog.Request
		cases []probelog.Case
	)
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for n := 1; sc.Scan(); n++ {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var t struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(line, &t); err != nil {
			return run, nil, nil, fmt.Errorf("line %d: %w", n, err)
		}
		var err error
		switch t.Type {
		case probelog.TypeRun:
			err = json.Unmarshal(line, &run)
		case probelog.TypeRequest:
			var q probelog.Request
			err = json.Unmarshal(line, &q)
			reqs = append(reqs, q)
		case probelog.TypeCase:
			var c probelog.Case
			err = json.Unmarshal(line, &c)
			cases = append(cases, c)
		}
		if err != nil {
			return run, nil, nil, fmt.Errorf("line %d: %w", n, err)
		}
	}
	return run, reqs, cases, sc.Err()
}

func caseOrder(exp string) []string {
	if exp == "0b" {
		return []string{probelog.CaseP, probelog.CaseD, probelog.CasePP, probelog.CasePD,
			probelog.CaseDP, probelog.CaseDD}
	}
	return []string{probelog.CaseAlone, probelog.CaseCross, probelog.CaseSame}
}

func hasCases(groups map[key]*group, names ...string) bool {
	for _, name := range names {
		if !slices.ContainsFunc(keysOf(groups), func(k key) bool { return k.cas == name }) {
			return false
		}
	}
	return true
}

func printGroups(w io.Writer, groups map[key]*group, order []string) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "round\tcase\tclass\tused\ttimeout\tinvalid\twall median ms\tprompt ms\teval ms")
	for _, k := range sortedKeys(groups, order) {
		g := groups[k]
		fmt.Fprintf(tw, "%d\t%s\t%s\t%d/%d\t%d\t%d\t%s\t%.0f\t%.0f\n", k.round, k.cas, k.class,
			len(g.lat), g.attempted, g.timeouts, g.invalid, fmtVal(g.med(), "%.0f"), median(g.prompt), median(g.eval))
	}
	tw.Flush()
	fmt.Fprintln(w)
}

func printCases(w io.Writer, cases []probelog.Case, order []string) {
	slices.SortStableFunc(cases, func(a, b probelog.Case) int {
		if a.Round != b.Round {
			return a.Round - b.Round
		}
		return slices.Index(order, a.Case) - slices.Index(order, b.Case)
	})
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "round\tcase\tcpuset A\tcpuset B\tVM swap-in pages\thost page-ins/s mean\tmax\thost avail min MB")
	for _, c := range cases {
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%d\t%.0f\t%.0f\t%.0f\n", c.Round, c.Case, c.CpusetA, c.CpusetB, c.SwapInPages,
			c.HostPagesInMean, c.HostPagesInMax, c.HostAvailMinMB)
	}
	tw.Flush()
	fmt.Fprintln(w)
}

func fmtVal(x val, f string) string {
	s := fmt.Sprintf(f, x.v)
	if x.lower {
		return ">=" + s
	}
	return s
}

// fmtRatios prints per-round values, ">=" marking a lower bound, then the range over rounds.
func fmtRatios(xs []val) string {
	var b bytes.Buffer
	b.WriteByte('[')
	for i, x := range xs {
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(fmtVal(x, "%.2f"))
	}
	fmt.Fprintf(&b, "] min %.2f max %.2f", minOf(xs), maxOf(xs))
	if anyLower(xs) {
		b.WriteString(" (has lower bounds)")
	}
	return b.String()
}
