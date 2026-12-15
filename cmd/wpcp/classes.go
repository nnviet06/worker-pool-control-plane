package main

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/nnviet06/worker-pool-control-plane/internal/ingress"
	"github.com/nnviet06/worker-pool-control-plane/internal/pool"
)

// classFlag is one duration per request class, set as "prefill=21s,decode=39s".
type classFlag map[pool.Class]time.Duration

func (f *classFlag) String() string {
	parts := make([]string, 0, len(*f))
	for _, c := range slices.Sorted(maps.Keys(*f)) {
		parts = append(parts, fmt.Sprintf("%s=%v", c, (*f)[c]))
	}
	return strings.Join(parts, ",")
}

func (f *classFlag) Set(s string) error {
	if *f == nil {
		*f = make(classFlag)
	}
	for part := range strings.SplitSeq(s, ",") {
		name, v, ok := strings.Cut(part, "=")
		if !ok || name == "" {
			return fmt.Errorf("want class=duration, got %q", part)
		}
		class := pool.Class(name)
		// Requests without a class take the global flags, so a second source would be ambiguous.
		if class == pool.DefaultClass {
			return fmt.Errorf("class %s takes -deadline and -attempt-timeout", class)
		}
		if _, dup := (*f)[class]; dup {
			return fmt.Errorf("class %s listed twice", class)
		}
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return fmt.Errorf("class %s: want a positive duration, got %q", class, v)
		}
		(*f)[class] = d
	}
	return nil
}

// classTimeouts joins per-class deadlines and attempt timeouts; a class missing from one gets zero.
func classTimeouts(deadlines, attempts classFlag) map[pool.Class]ingress.Timeouts {
	t := make(map[pool.Class]ingress.Timeouts, len(deadlines)+len(attempts))
	for c, d := range deadlines {
		t[c] = ingress.Timeouts{Deadline: d, AttemptTimeout: attempts[c]}
	}
	for c, a := range attempts {
		t[c] = ingress.Timeouts{Deadline: deadlines[c], AttemptTimeout: a}
	}
	return t
}
