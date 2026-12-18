// Package discovery reports which workers exist: a static list, or the EndpointSlices of a Service.
package discovery

import (
	"context"
	"slices"
)

// Endpoint is one worker: a stable ID and the address its client dials.
type Endpoint struct {
	ID, Addr string
}

// Source reports the worker set.
type Source interface {
	// Watch calls update with the whole worker set on each change, until ctx ends.
	Watch(ctx context.Context, update func([]Endpoint)) error
}

// Static is a worker set that never changes.
type Static []Endpoint

// Watch reports the list once, then waits for ctx to end.
func (s Static) Watch(ctx context.Context, update func([]Endpoint)) error {
	update(slices.Clone(s))
	<-ctx.Done()
	return nil
}
