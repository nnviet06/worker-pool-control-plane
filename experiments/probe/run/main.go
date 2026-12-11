// Command run drives experiment 0 against the two Ollama workers of compose.yaml and writes one
// JSONL line per request and per case. Protocol and setup are in experiments/probe/README.md.
//
//	go run ./experiments/probe/run -exp 0a -out 0a.jsonl
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nnviet06/worker-pool-control-plane/experiments/probe/probelog"
)

type config struct {
	exp, model, out, cases string
	urlA, urlB             string
	containerA, containerB string
	setA, setB             string
	rounds, n, warmup      int
	timeout                time.Duration
	hostPaging             bool
}

// caseSpec is one configuration: what worker A measures, what loops run beside it, where B sits.
type caseSpec struct {
	name     string
	measured []string // classes sent to A in turn, one request in flight
	bgA      []string // background loops on A, one request in flight each
	bgB      []string // background loops on B, one request in flight each
	bSet     string   // cpuset applied to B before the case; "" leaves it
}

func main() {
	var cfg config
	flag.StringVar(&cfg.exp, "exp", "", "experiment: 0a or 0b")
	flag.StringVar(&cfg.out, "out", "", "JSONL output file")
	flag.StringVar(&cfg.model, "model", "llama32-1b-q4-t6", "Ollama model, thread count fixed by its Modelfile")
	flag.StringVar(&cfg.cases, "cases", "", "comma-separated subset of cases; default all")
	flag.IntVar(&cfg.rounds, "rounds", 3, "rounds; case order rotates every round")
	flag.IntVar(&cfg.n, "n", 10, "measured requests per class per case (0a) or per case (0b)")
	flag.IntVar(&cfg.warmup, "warmup", 3, "unmeasured requests at the start of each case")
	flag.DurationVar(&cfg.timeout, "timeout", 60*time.Second, "per-request timeout")
	flag.StringVar(&cfg.urlA, "a", "http://127.0.0.1:11434", "worker A")
	flag.StringVar(&cfg.urlB, "b", "http://127.0.0.1:11435", "worker B")
	flag.StringVar(&cfg.containerA, "a-container", "ollama-a", "container of worker A, read for VM swap-ins")
	flag.StringVar(&cfg.containerB, "b-container", "ollama-b", "container of worker B, moved between core sets")
	flag.StringVar(&cfg.setA, "set-a", "2-7", "core set of A")
	flag.StringVar(&cfg.setB, "set-b", "8-13", "core set of B")
	flag.BoolVar(&cfg.hostPaging, "host-paging", runtime.GOOS == "windows", "sample Windows page-ins")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, cfg); err != nil {
		fmt.Fprintln(os.Stderr, "run:", err)
		os.Exit(1)
	}
}

// casesFor returns the cases of the experiment, filtered by -cases.
func casesFor(cfg config) ([]caseSpec, error) {
	p, d := probelog.Prefill, probelog.Decode
	var all []caseSpec
	switch cfg.exp {
	case "0a":
		pd := []string{p, d}
		all = []caseSpec{
			{name: probelog.CaseAlone, measured: pd, bSet: cfg.setB},
			{name: probelog.CaseCross, measured: pd, bgB: pd, bSet: cfg.setB},
			{name: probelog.CaseSame, measured: pd, bgB: pd, bSet: cfg.setA},
		}
	case "0b":
		all = []caseSpec{
			{name: probelog.CaseP, measured: []string{p}},
			{name: probelog.CaseD, measured: []string{d}},
			{name: probelog.CasePP, measured: []string{p}, bgA: []string{p}},
			{name: probelog.CasePD, measured: []string{p}, bgA: []string{d}},
			{name: probelog.CaseDP, measured: []string{d}, bgA: []string{p}},
			{name: probelog.CaseDD, measured: []string{d}, bgA: []string{d}},
		}
	default:
		return nil, fmt.Errorf("-exp must be 0a or 0b")
	}
	if cfg.cases == "" {
		return all, nil
	}
	var out []caseSpec
	for name := range strings.SplitSeq(cfg.cases, ",") {
		i := slices.IndexFunc(all, func(c caseSpec) bool { return c.name == name })
		if i < 0 {
			return nil, fmt.Errorf("unknown case %q for %s", name, cfg.exp)
		}
		out = append(out, all[i])
	}
	return out, nil
}

type runner struct {
	cfg    config
	client *http.Client
	host   hostSampler

	mu     sync.Mutex
	enc    *json.Encoder
	encErr error
}

// run executes every round; case order rotates by one each round so drift spreads over cases.
func run(ctx context.Context, cfg config) error {
	if cfg.out == "" {
		return fmt.Errorf("-out is required")
	}
	specs, err := casesFor(cfg)
	if err != nil {
		return err
	}
	f, err := os.Create(cfg.out)
	if err != nil {
		return err
	}
	defer f.Close()

	r := &runner{cfg: cfg, client: &http.Client{}, enc: json.NewEncoder(f)}
	if cfg.hostPaging {
		if err := r.host.start(ctx); err != nil {
			fmt.Fprintln(os.Stderr, "host paging off:", err)
		}
		defer r.host.stop()
	}
	if cfg.exp == "0a" {
		defer r.moveB(context.Background(), cfg.setB) // never leave B on A's core set
	}
	r.write(probelog.Run{
		Type: probelog.TypeRun, Exp: cfg.exp, Model: cfg.model, Rounds: cfg.rounds, N: cfg.n,
		Warmup: cfg.warmup, Timeout: cfg.timeout.String(), Args: os.Args[1:], Start: time.Now(),
	})
	for round := 1; round <= cfg.rounds; round++ {
		for i := range specs {
			c := specs[(i+round-1)%len(specs)]
			if err := r.runCase(ctx, round, c); err != nil {
				return err
			}
		}
	}
	return r.encErr
}

// runCase sends the warm-up requests to A, starts the background loops, sends the measured
// requests to A one at a time, stops the loops and writes the case line. Warm-up runs before the
// loops: it brings the model back into RAM and must not itself be held up by contention.
func (r *runner) runCase(ctx context.Context, round int, c caseSpec) error {
	fmt.Fprintf(os.Stderr, "round %d case %s\n", round, c.name)
	if err := r.waitIdle(ctx); err != nil {
		return err
	}
	if c.bSet != "" {
		if err := r.moveB(ctx, c.bSet); err != nil {
			return err
		}
	}
	line := probelog.Case{Type: probelog.TypeCase, Exp: r.cfg.exp, Round: round, Case: c.name}
	if err := r.checkSets(ctx, c, &line); err != nil {
		return err
	}
	swap0, swapErr := vmSwapIn(ctx, r.cfg.containerA)
	r.host.reset()
	line.Start = time.Now()

	for i := range r.cfg.warmup {
		r.send(ctx, round, c.name, probelog.RoleWarmup, c.measured[i%len(c.measured)])
	}
	bgCtx, stopBg := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for _, class := range c.bgA {
		wg.Go(func() { r.loop(bgCtx, round, c.name, "a", r.cfg.urlA, class) })
	}
	for _, class := range c.bgB {
		wg.Go(func() { r.loop(bgCtx, round, c.name, "b", r.cfg.urlB, class) })
	}
	if len(c.bgA)+len(c.bgB) > 0 {
		select { // let every loop have its first request in flight before measuring
		case <-ctx.Done():
		case <-time.After(loopSettle):
		}
	}
	timeouts := map[string]int{}
	for range r.cfg.n {
		for _, class := range c.measured {
			if settled(c.name, timeouts[class], r.cfg.n) {
				continue
			}
			if r.send(ctx, round, c.name, probelog.RoleMeasured, class).Status == probelog.StatusTimeout {
				timeouts[class]++
			}
		}
	}
	stopBg()
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return err
	}

	line.End = time.Now()
	r.host.snapshot(&line)
	line.SwapInPages = -1
	if swap1, err := vmSwapIn(ctx, r.cfg.containerA); err == nil && swapErr == nil {
		line.SwapInPages = swap1 - swap0
	}
	r.write(line)
	return nil
}

const loopSettle = 2 * time.Second

// settled reports whether a class in a bounded case has more than n/2 timeouts: its median is then
// at least the timeout whatever the remaining requests do, so they are skipped.
func settled(cas string, timeouts, n int) bool {
	return probelog.Bounded(cas) && timeouts > n/2
}

// send makes one request to A, writes it, prints a progress line and returns it.
func (r *runner) send(ctx context.Context, round int, cas, role, class string) probelog.Request {
	rec := r.newRequest(round, cas, role, "a", class)
	generate(ctx, r.client, r.cfg.urlA, r.cfg.model, class, r.cfg.timeout, &rec)
	if ctx.Err() != nil {
		return rec
	}
	r.write(rec)
	fmt.Fprintf(os.Stderr, "  %-8s %-7s %7.0f ms %s %s\n", role, class, rec.WallMs, rec.Status, rec.Invalid)
	return rec
}

const (
	idleCPU   = 5.0             // percent of one vCPU; an idle worker sits near 0
	idlePing  = 2 * time.Second // a one-token request on an idle worker takes well under this
	idleTries = 6
	idleWait  = 10 * time.Second
)

// waitIdle returns once no worker is busy, so a request cut off by a timeout cannot run on into the
// next case. It gives up after idleTries checks and stops the run; restarting is left to a person.
func (r *runner) waitIdle(ctx context.Context) error {
	var busy string
	for range idleTries {
		var err error
		if busy, err = r.busy(ctx); err != nil || busy == "" {
			return err
		}
		fmt.Fprintln(os.Stderr, "  waiting, busy:", busy)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(idleWait):
		}
	}
	return fmt.Errorf("workers not idle: %s", busy)
}

// busy says what keeps the workers from idle, or returns "" when CPU is low and each worker answers
// a one-token request fast. B is checked only in 0a; in 0b it is stopped.
func (r *runner) busy(ctx context.Context) (string, error) {
	args := []string{"stats", "--no-stream", "--format", "{{.Name}} {{.CPUPerc}}", r.cfg.containerA}
	if r.cfg.exp == "0a" {
		args = append(args, r.cfg.containerB)
	}
	out, err := exec.CommandContext(ctx, "docker", args...).Output()
	if err != nil {
		return "", fmt.Errorf("docker stats: %w", err)
	}
	for line := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
		f := strings.Fields(line)
		if len(f) != 2 {
			continue
		}
		cpu, err := strconv.ParseFloat(strings.TrimSuffix(f[1], "%"), 64)
		if err != nil {
			return "", fmt.Errorf("docker stats line %q: %w", line, err)
		}
		if cpu > idleCPU {
			return fmt.Sprintf("%s at %.0f%% CPU", f[0], cpu), nil
		}
	}
	workers := map[string]string{"A": r.cfg.urlA}
	if r.cfg.exp == "0a" {
		workers["B"] = r.cfg.urlB // also brings B's memory back before it runs next to A
	}
	for _, name := range []string{"A", "B"} {
		url, ok := workers[name]
		if !ok {
			continue
		}
		d, err := ping(ctx, r.client, url, r.cfg.model)
		if err != nil {
			return name + ": " + err.Error(), nil
		}
		if d > idlePing {
			return fmt.Sprintf("%s answered a one-token request in %v", name, d.Round(time.Millisecond)), nil
		}
	}
	return "", nil
}

// loop keeps exactly one request of the class in flight on one worker until ctx ends.
// The request cut off at the end of the case is not written.
func (r *runner) loop(ctx context.Context, round int, cas, worker, url, class string) {
	for ctx.Err() == nil {
		rec := r.newRequest(round, cas, probelog.RoleBackground, worker, class)
		generate(ctx, r.client, url, r.cfg.model, class, r.cfg.timeout, &rec)
		if ctx.Err() != nil {
			return
		}
		r.write(rec)
		if rec.Status != probelog.StatusOK {
			select { // a worker that fails at once must not turn the loop into a busy spin
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}
}

func (r *runner) newRequest(round int, cas, role, worker, class string) probelog.Request {
	return probelog.Request{
		Type: probelog.TypeRequest, Exp: r.cfg.exp, Round: round, Case: cas,
		Role: role, Worker: worker, Class: class,
	}
}

// moveB sets B's cpuset; the container keeps running and its model stays loaded.
func (r *runner) moveB(ctx context.Context, set string) error {
	out, err := exec.CommandContext(ctx, "docker", "update", "--cpuset-cpus", set, r.cfg.containerB).CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker update %s: %v: %s", r.cfg.containerB, err, out)
	}
	return nil
}

// checkSets reads both cpusets back from Docker into line and stops the run if A is off its set
// or B is not where the case put it.
func (r *runner) checkSets(ctx context.Context, c caseSpec, line *probelog.Case) error {
	var err error
	if line.CpusetA, err = cpuset(ctx, r.cfg.containerA); err != nil {
		return err
	}
	if line.CpusetB, err = cpuset(ctx, r.cfg.containerB); err != nil {
		return err
	}
	if line.CpusetA != r.cfg.setA {
		return fmt.Errorf("case %s: A on cpuset %q, want %q", c.name, line.CpusetA, r.cfg.setA)
	}
	if c.bSet != "" && line.CpusetB != c.bSet {
		return fmt.Errorf("case %s: B on cpuset %q, want %q", c.name, line.CpusetB, c.bSet)
	}
	return nil
}

// cpuset returns the cpuset Docker holds for a container.
func cpuset(ctx context.Context, container string) (string, error) {
	out, err := exec.CommandContext(ctx, "docker", "inspect", "-f", "{{.HostConfig.CpusetCpus}}", container).Output()
	if err != nil {
		return "", fmt.Errorf("docker inspect %s: %w", container, err)
	}
	return strings.TrimSpace(string(out)), nil
}

// write appends one JSON line; the first error is kept and returned at the end of the run.
func (r *runner) write(v any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.enc.Encode(v); err != nil && r.encErr == nil {
		r.encErr = err
	}
}
