// Command perturb writes a noisy copy of a slowdown table for the secondary run of experiment 3.
// Each cell is scaled by a random factor; draws repeat until a placement choice of the scorer flips.
//
//	go run ./experiments/perturb    # deploy/compose/slowdown.json to slowdown-perturbed.json
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"os"

	"github.com/nnviet06/worker-pool-control-plane/internal/picker/slowdown"
)

// Fixed before the first draw, so the table is never picked by hand.
const (
	seed       = 24
	lowFactor  = 0.5
	highFactor = 1.5
	maxDraws   = 1000
)

func main() {
	in := flag.String("in", "deploy/compose/slowdown.json", "exact table")
	out := flag.String("out", "deploy/compose/slowdown-perturbed.json", "perturbed table to write")
	flag.Parse()
	if err := run(*in, *out); err != nil {
		fmt.Fprintln(os.Stderr, "perturb:", err)
		os.Exit(1)
	}
}

func run(in, out string) error {
	exact, err := slowdown.Load(in)
	if err != nil {
		return err
	}
	rng := rand.New(rand.NewPCG(seed, seed))
	for draw := 1; draw <= maxDraws; draw++ {
		noisy, err := perturb(exact, rng)
		if err != nil {
			return err
		}
		flipped := flips(exact, noisy)
		if len(flipped) == 0 {
			continue
		}
		raw, err := json.MarshalIndent(noisy, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(out, append(raw, '\n'), 0o644); err != nil {
			return err
		}
		fmt.Printf("draw %d, seed %d, factors %.1f–%.1f\n", draw, seed, lowFactor, highFactor)
		for _, f := range flipped {
			fmt.Println("flipped:", f)
		}
		return nil
	}
	return fmt.Errorf("no draw in %d flips a choice", maxDraws)
}

// perturb scales every cell by a factor in [lowFactor, highFactor), rounded to two decimals.
func perturb(t *slowdown.Table, rng *rand.Rand) (*slowdown.Table, error) {
	n := len(t.Classes)
	cells := make([][]float64, n)
	for i := range cells {
		cells[i] = make([]float64, n)
		for j := range cells[i] {
			f := lowFactor + (highFactor-lowFactor)*rng.Float64()
			cells[i][j] = math.Round(t.Slowdown[i][j]*f*100) / 100
		}
	}
	raw, err := json.Marshal(slowdown.Table{Classes: t.Classes, Slowdown: cells, Source: t.Source})
	if err != nil {
		return nil, err
	}
	return slowdown.Parse(bytes.NewReader(raw)) // checks the table and builds its class index
}

// flips lists the incoming classes whose preferred running neighbour differs between the tables.
// With cap 2 the scorer only chooses between workers running one request each, by pair total.
func flips(exact, noisy *slowdown.Table) []string {
	var out []string
	for _, c := range exact.Classes {
		a, b := preferred(exact, c), preferred(noisy, c)
		if a != b {
			out = append(out, fmt.Sprintf("%s goes next to %s instead of %s", c, b, a))
		}
	}
	return out
}

// preferred returns the running class with the lowest pair total for incoming class c.
func preferred(t *slowdown.Table, c string) string {
	best, bestTotal := "", math.Inf(1)
	for _, r := range t.Classes {
		if total := t.Ratio(r, c) + t.Ratio(c, r); total < bestTotal {
			best, bestTotal = r, total
		}
	}
	return best
}
