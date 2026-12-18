package main

import (
	"errors"
	"fmt"
	"strings"

	"github.com/nnviet06/worker-pool-control-plane/internal/discovery"
)

// newSource builds the worker source named by -discovery.
func newSource(name string, workers workersFlag, service, port string) (discovery.Source, error) {
	switch name {
	case "static":
		if len(workers) == 0 {
			return nil, errors.New("-workers is required with -discovery static")
		}
		if service != "" {
			return nil, errors.New("-k8s-service is only for -discovery kubernetes")
		}
		src := make(discovery.Static, len(workers))
		for i, w := range workers {
			src[i] = discovery.Endpoint{ID: w.id, Addr: w.addr}
		}
		return src, nil
	case "kubernetes":
		if len(workers) > 0 {
			return nil, errors.New("-workers is only for -discovery static")
		}
		if service == "" || port == "" {
			return nil, errors.New("-k8s-service and -k8s-port are required with -discovery kubernetes")
		}
		return discovery.InCluster(service, port)
	}
	return nil, fmt.Errorf("-discovery %q, want static or kubernetes", name)
}

type workerAddr struct {
	id, addr string
}

// workersFlag is the static worker list, set as "a=host:port,b=host:port".
type workersFlag []workerAddr

func (f *workersFlag) String() string {
	parts := make([]string, len(*f))
	for i, w := range *f {
		parts[i] = w.id + "=" + w.addr
	}
	return strings.Join(parts, ",")
}

func (f *workersFlag) Set(s string) error {
	seen := make(map[string]bool, len(*f))
	for _, w := range *f {
		seen[w.id] = true
	}
	for part := range strings.SplitSeq(s, ",") {
		id, addr, ok := strings.Cut(part, "=")
		if !ok || id == "" || addr == "" {
			return fmt.Errorf("want id=host:port, got %q", part)
		}
		if seen[id] {
			return fmt.Errorf("worker %s listed twice", id)
		}
		seen[id] = true
		*f = append(*f, workerAddr{id, addr})
	}
	return nil
}
