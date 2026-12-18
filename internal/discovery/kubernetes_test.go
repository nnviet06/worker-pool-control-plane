package discovery

import (
	"context"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

const ns = "wpcp"

func ptr[T any](v T) *T { return &v }

func slice(name, service string, eps ...discoveryv1.Endpoint) *discoveryv1.EndpointSlice {
	return &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: ns,
			Labels: map[string]string{discoveryv1.LabelServiceName: service},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints:   eps,
		Ports: []discoveryv1.EndpointPort{
			{Name: ptr("metrics"), Port: ptr(int32(9000))},
			{Name: ptr("grpc"), Port: ptr(int32(50051))},
		},
	}
}

// endpoint is pod's endpoint at ip; a nil ready leaves the condition unset.
func endpoint(pod, ip string, ready *bool) discoveryv1.Endpoint {
	return discoveryv1.Endpoint{
		Addresses:  []string{ip},
		Conditions: discoveryv1.EndpointConditions{Ready: ready},
		TargetRef:  &corev1.ObjectReference{Kind: "Pod", Name: pod, Namespace: ns},
	}
}

func TestReady(t *testing.T) {
	noPort := slice("no-port", "fakeworker", endpoint("p", "10.0.0.9", nil))
	noPort.Ports = []discoveryv1.EndpointPort{{Name: ptr("metrics"), Port: ptr(int32(9000))}}
	noRef := endpoint("", "10.0.0.4", nil)
	noRef.TargetRef = nil
	ipv6 := slice("v6", "fakeworker", endpoint("a", "fd00::1", nil))
	ipv6.AddressType = discoveryv1.AddressTypeIPv6
	got := ready([]*discoveryv1.EndpointSlice{
		slice("one", "fakeworker",
			endpoint("b", "10.0.0.2", ptr(true)),
			endpoint("not-ready", "10.0.0.3", ptr(false)),
			discoveryv1.Endpoint{TargetRef: &corev1.ObjectReference{Name: "no-address"}},
			noRef),
		slice("two", "fakeworker", endpoint("a", "10.0.0.1", nil), endpoint("b", "10.0.0.2", ptr(true))),
		noPort,
		ipv6,
	}, "grpc")
	want := []Endpoint{{"10.0.0.4", "10.0.0.4:50051"}, {"a", "10.0.0.1:50051"}, {"b", "10.0.0.2:50051"}}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestEndpointSlicesFollowsChanges(t *testing.T) {
	client := fake.NewClientset(
		slice("fw-1", "fakeworker", endpoint("a", "10.0.0.1", ptr(true)), endpoint("b", "10.0.0.2", ptr(false))),
		slice("other-1", "other", endpoint("x", "10.0.1.1", ptr(true))),
	)
	src := EndpointSlices{Client: client, Namespace: ns, Service: "fakeworker", Port: "grpc"}
	updates := make(chan []Endpoint, 16)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- src.Watch(ctx, func(eps []Endpoint) { updates <- eps }) }()

	first := next(t, updates)
	if want := []Endpoint{{"a", "10.0.0.1:50051"}}; !slices.Equal(first, want) {
		t.Fatalf("first update %v, want %v: only ready endpoints of the fakeworker Service", first, want)
	}

	api := client.DiscoveryV1().EndpointSlices(ns)
	steps := []struct {
		name   string
		change func() error
		want   []Endpoint
	}{
		{"b becomes ready", func() error {
			_, err := api.Update(ctx, slice("fw-1", "fakeworker", endpoint("a", "10.0.0.1", ptr(true)), endpoint("b", "10.0.0.2", ptr(true))), metav1.UpdateOptions{})
			return err
		}, []Endpoint{{"a", "10.0.0.1:50051"}, {"b", "10.0.0.2:50051"}}},
		{"second slice", func() error {
			_, err := api.Create(ctx, slice("fw-2", "fakeworker", endpoint("c", "10.0.0.3", nil)), metav1.CreateOptions{})
			return err
		}, []Endpoint{{"a", "10.0.0.1:50051"}, {"b", "10.0.0.2:50051"}, {"c", "10.0.0.3:50051"}}},
		{"first slice deleted", func() error {
			return api.Delete(ctx, "fw-1", metav1.DeleteOptions{})
		}, []Endpoint{{"c", "10.0.0.3:50051"}}},
	}
	for _, s := range steps {
		if err := s.change(); err != nil {
			t.Fatal(err)
		}
		waitFor(t, updates, s.name, s.want)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Watch returned %v after ctx ended, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Watch did not return after ctx ended")
	}
}

func next(t *testing.T, updates <-chan []Endpoint) []Endpoint {
	t.Helper()
	select {
	case eps := <-updates:
		return eps
	case <-time.After(5 * time.Second):
		t.Fatal("no update")
		return nil
	}
}

// waitFor reads updates until one equals want.
func waitFor(t *testing.T, updates <-chan []Endpoint, step string, want []Endpoint) {
	t.Helper()
	var last []Endpoint
	for end := time.After(5 * time.Second); ; {
		select {
		case last = <-updates:
			if slices.Equal(last, want) {
				return
			}
		case <-end:
			t.Fatalf("%s: last update %v, want %v", step, last, want)
		}
	}
}
