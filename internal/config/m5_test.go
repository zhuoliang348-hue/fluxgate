package config

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestM5Settings(t *testing.T) {
	raw, err := os.ReadFile("../../configs/gateway.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	legacy, _, _ := strings.Cut(string(raw), "tracing:")
	name := filepath.Join(t.TempDir(), "legacy.yaml")
	if err = os.WriteFile(name, []byte(legacy), 0600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(name)
	if err != nil {
		t.Fatal(err)
	}
	if c.Tracing != (TracingConfig{ServiceName: "fluxgate", SampleRatio: 1, Exporter: "none"}) || c.Pprof != (PprofConfig{ListenAddr: "127.0.0.1:6060"}) {
		t.Fatal(c.Tracing, c.Pprof)
	}
	for _, addr := range []string{"localhost:6060", "[::1]:6060", "127.0.0.1:6060"} {
		c.Pprof.ListenAddr = addr
		if err := c.Validate(); err != nil {
			t.Fatal(err)
		}
	}
	for _, change := range []func(*Config){
		func(x *Config) { x.Tracing.SampleRatio = math.NaN() },
		func(x *Config) { x.Tracing.SampleRatio = 1.01 },
		func(x *Config) { x.Tracing.SampleRatio = -.01 },
		func(x *Config) { x.Tracing.ServiceName = " " },
		func(x *Config) { x.Tracing.Exporter = "grpc" },
		func(x *Config) { x.Tracing.Exporter = "otlp_http"; x.Tracing.Endpoint = "file:///unsafe" },
		func(x *Config) { x.Pprof.ListenAddr = "[::]:6060" },
		func(x *Config) { x.Pprof.ListenAddr = "127.0.0.1:65536" },
	} {
		bad := *c
		change(&bad)
		if bad.Validate() == nil {
			t.Fatal(bad.Tracing, bad.Pprof)
		}
	}
	c.Tracing = TracingConfig{Enabled: true, ServiceName: "fluxgate", Exporter: "otlp_http", Endpoint: "http://localhost:4318/v1/traces", SampleRatio: 0}
	if err = c.Validate(); err != nil {
		t.Fatal(err)
	}
	if _, err = Load("../../deploy/fluxgate.yaml"); err != nil {
		t.Fatal(err)
	}
}
