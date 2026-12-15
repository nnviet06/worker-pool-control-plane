package main

import (
	"maps"
	"testing"
	"time"

	"github.com/nnviet06/worker-pool-control-plane/internal/ingress"
	"github.com/nnviet06/worker-pool-control-plane/internal/pool"
)

func TestClassFlag(t *testing.T) {
	var f classFlag
	if err := f.Set("prefill=21s,decode=39s"); err != nil {
		t.Fatal(err)
	}
	if want := (classFlag{"prefill": 21 * time.Second, "decode": 39 * time.Second}); !maps.Equal(f, want) {
		t.Fatalf("parsed %v", f)
	}
	if err := f.Set("prefill=1s"); err == nil {
		t.Error("a class set again by a second flag was accepted")
	}
	for _, bad := range []string{"prefill", "=1s", "prefill=", "prefill=soon", "prefill=0s", "prefill=-1s", "a=1s,a=2s", "default=1s"} {
		var f classFlag
		if err := f.Set(bad); err == nil {
			t.Errorf("Set(%q) accepted", bad)
		}
	}
}

func TestClassTimeouts(t *testing.T) {
	got := classTimeouts(classFlag{"prefill": 21 * time.Second}, classFlag{"prefill": 20 * time.Second, "decode": 38 * time.Second})
	want := map[pool.Class]ingress.Timeouts{
		"prefill": {Deadline: 21 * time.Second, AttemptTimeout: 20 * time.Second},
		"decode":  {AttemptTimeout: 38 * time.Second},
	}
	if !maps.Equal(got, want) {
		t.Fatalf("got %v", got)
	}
}
