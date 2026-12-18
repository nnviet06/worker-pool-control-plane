package discovery

import (
	"context"
	"fmt"
	"maps"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"

	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

const namespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

// EndpointSlices is the worker set of one Kubernetes Service: its ready endpoints on a named port.
type EndpointSlices struct {
	Client    kubernetes.Interface
	Namespace string
	Service   string
	Port      string
}

// InCluster returns the EndpointSlices of service in the proxy's own namespace, read as its pod.
func InCluster(service, port string) (EndpointSlices, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return EndpointSlices{}, fmt.Errorf("discovery: %w", err)
	}
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return EndpointSlices{}, fmt.Errorf("discovery: %w", err)
	}
	ns, err := os.ReadFile(namespaceFile)
	if err != nil {
		return EndpointSlices{}, fmt.Errorf("discovery: %w", err)
	}
	return EndpointSlices{Client: client, Namespace: strings.TrimSpace(string(ns)), Service: service, Port: port}, nil
}

// Watch reports the ready endpoints once the slices are listed, then after each change.
func (s EndpointSlices) Watch(ctx context.Context, update func([]Endpoint)) error {
	factory := informers.NewSharedInformerFactoryWithOptions(s.Client, 0,
		informers.WithNamespace(s.Namespace),
		informers.WithTweakListOptions(func(o *metav1.ListOptions) {
			o.LabelSelector = discoveryv1.LabelServiceName + "=" + s.Service
		}))
	informer := factory.Discovery().V1().EndpointSlices()
	changed := make(onChange, 1)
	if _, err := informer.Informer().AddEventHandler(changed); err != nil {
		return fmt.Errorf("discovery: %w", err)
	}
	ctx, cancel := context.WithCancel(ctx)
	factory.Start(ctx.Done())
	defer factory.Shutdown()
	defer cancel() // first, so Shutdown does not wait for an informer still running
	for _, synced := range factory.WaitForCacheSync(ctx.Done()) {
		if !synced {
			return nil // ctx ended first
		}
	}
	for {
		list, err := informer.Lister().List(labels.Everything())
		if err != nil {
			return fmt.Errorf("discovery: %w", err)
		}
		update(ready(list, s.Port))
		select {
		case <-ctx.Done():
			return nil
		case <-changed:
		}
	}
}

// onChange is the informer's event handler: it marks a change, and Watch lists every slice again.
type onChange chan struct{}

func (c onChange) OnAdd(any, bool)   { c.mark() }
func (c onChange) OnUpdate(any, any) { c.mark() }
func (c onChange) OnDelete(any)      { c.mark() }

func (c onChange) mark() {
	select {
	case c <- struct{}{}:
	default: // one mark already waits
	}
}

// ready returns the ready endpoints of list on the named port, one per pod, sorted by ID.
func ready(list []*discoveryv1.EndpointSlice, port string) []Endpoint {
	byID := make(map[string]Endpoint)
	for _, sl := range list {
		number, ok := portNumber(sl, port)
		// A dual-stack pod is in one slice per family; taking both would flip its address.
		if !ok || sl.AddressType != discoveryv1.AddressTypeIPv4 {
			continue
		}
		for _, e := range sl.Endpoints {
			// The API reads a missing ready condition as ready.
			if len(e.Addresses) == 0 || (e.Conditions.Ready != nil && !*e.Conditions.Ready) {
				continue
			}
			id := e.Addresses[0]
			if e.TargetRef != nil && e.TargetRef.Name != "" {
				id = e.TargetRef.Name // a replaced pod gets a new name, so it joins as a new worker
			}
			byID[id] = Endpoint{ID: id, Addr: net.JoinHostPort(e.Addresses[0], strconv.Itoa(int(number)))}
		}
	}
	return slices.SortedFunc(maps.Values(byID), func(a, b Endpoint) int { return strings.Compare(a.ID, b.ID) })
}

// portNumber returns the number of sl's port called name.
func portNumber(sl *discoveryv1.EndpointSlice, name string) (int32, bool) {
	for _, p := range sl.Ports {
		if p.Name != nil && *p.Name == name && p.Port != nil {
			return *p.Port, true
		}
	}
	return 0, false
}
