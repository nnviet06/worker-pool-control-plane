package discovery

import (
	"context"
	"slices"
	"testing"
)

func TestStaticReportsOnceUntilDone(t *testing.T) {
	list := Static{{"a", "127.0.0.1:1"}, {"b", "127.0.0.1:2"}}
	ctx, cancel := context.WithCancel(context.Background())
	var calls [][]Endpoint
	done := make(chan error)
	go func() {
		done <- list.Watch(ctx, func(eps []Endpoint) {
			calls = append(calls, eps)
			cancel()
		})
	}()
	if err := <-done; err != nil {
		t.Fatalf("Watch() = %v", err)
	}
	if len(calls) != 1 || !slices.Equal(calls[0], list) {
		t.Fatalf("updates = %v, want the list once", calls)
	}
	calls[0][0].ID = "changed"
	if list[0].ID != "a" {
		t.Fatal("update received the list itself, not a copy")
	}
}
