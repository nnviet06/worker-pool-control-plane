package main

import (
	"slices"
	"testing"
)

func TestNewSourceChecksFlags(t *testing.T) {
	static := workersFlag{{"a", "127.0.0.1:50051"}}
	if _, err := newSource("static", static, "", "grpc"); err != nil {
		t.Fatalf("static with -workers: %v", err)
	}
	for _, tc := range []struct {
		name, discovery, service, port string
		workers                        workersFlag
	}{
		{"static without workers", "static", "", "grpc", nil},
		{"static with a service", "static", "fakeworker", "grpc", static},
		{"kubernetes with workers", "kubernetes", "fakeworker", "grpc", static},
		{"kubernetes without a service", "kubernetes", "", "grpc", nil},
		{"kubernetes without a port", "kubernetes", "fakeworker", "", nil},
		{"unknown source", "consul", "", "grpc", nil},
	} {
		if _, err := newSource(tc.discovery, tc.workers, tc.service, tc.port); err == nil {
			t.Errorf("%s: accepted", tc.name)
		}
	}
}

func TestWorkersFlag(t *testing.T) {
	var f workersFlag
	if err := f.Set("a=127.0.0.1:50051,b=127.0.0.1:50052"); err != nil {
		t.Fatal(err)
	}
	want := workersFlag{{"a", "127.0.0.1:50051"}, {"b", "127.0.0.1:50052"}}
	if !slices.Equal(f, want) {
		t.Fatalf("parsed %v", f)
	}
	for _, bad := range []string{"a", "=host:1", "a=", "a=h:1,a=h:2"} {
		var f workersFlag
		if err := f.Set(bad); err == nil {
			t.Errorf("Set(%q) accepted", bad)
		}
	}
}
