package config

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func example(t *testing.T) *Config {
	t.Helper()
	t.Setenv("FLUXGATE_LISTEN_ADDR", "[::1]:8081")
	t.Setenv("FLUXGATE_LOG_LEVEL", "DEBUG")
	c, err := Load("../../configs/gateway.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestLoad(t *testing.T) {
	c := example(t)
	if c.Server.ListenAddr != "[::1]:8081" || c.Logging.Level != "DEBUG" || c.Server.ShutdownDrainTimeout != 30*time.Second ||
		c.Transport.MaxIdleConnsPerHost != 256 || c.Upstreams[0].Models[0] != "mock-gpt" || c.Upstreams[0].Timeout != 2*time.Minute {
		t.Fatalf("unexpected config %+v", c)
	}
	t.Setenv("FLUXGATE_LISTEN_ADDR", "localhost:65536")
	if _, err := Load("../../configs/gateway.example.yaml"); err == nil || !strings.Contains(err.Error(), "listen_addr") {
		t.Fatalf("env validation: %v", err)
	}
	path := filepath.Join(t.TempDir(), "bad.yaml")
	if _, err := Load(path); !os.IsNotExist(err) {
		t.Fatalf("missing file: %v", err)
	}
	for _, body := range []string{"bogus: true", "server:\n  idle_timeout: slow", "{}\n---\n{}", "logging: {}\nlogging: {}"} {
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := Load(path); err == nil || strings.Contains(err.Error(), "listen_addr") {
			t.Fatalf("%q: %v", body, err)
		}
	}
}

func TestValidation(t *testing.T) {
	for _, tc := range []struct {
		field  string
		change func(*Config)
	}{
		{"listen_addr", func(c *Config) { c.Server.ListenAddr = ":0" }},
		{"listen_addr", func(c *Config) { c.Server.ListenAddr = "invalid" }},
		{"listen_addr", func(c *Config) { c.Server.ListenAddr = ":http" }},
		{"read_header_timeout", func(c *Config) { c.Server.ReadHeaderTimeout = 0 }},
		{"idle_timeout", func(c *Config) { c.Server.IdleTimeout = -1 }},
		{"shutdown_drain_timeout", func(c *Config) { c.Server.ShutdownDrainTimeout = 0 }},
		{"level", func(c *Config) { c.Logging.Level = "odd" }},
		{"format", func(c *Config) { c.Logging.Format = "yaml" }},
		{"max_idle_conns", func(c *Config) { c.Transport.MaxIdleConnsPerHost = 0 }},
		{"idle_conn_timeout", func(c *Config) { c.Transport.IdleConnTimeout = 0 }},
		{"response_header_timeout", func(c *Config) { c.Transport.ResponseHeaderTimeout = -1 }},
		{"dial_timeout", func(c *Config) { c.Transport.DialTimeout = 0 }},
		{"upstreams", func(c *Config) { c.Upstreams = nil }},
		{"name", func(c *Config) { c.Upstreams = append(c.Upstreams, c.Upstreams[0]) }},
		{"provider_type", func(c *Config) { c.Upstreams[0].ProviderType = "bad" }},
		{"base_url", func(c *Config) { c.Upstreams[0].BaseURL = "http://upstream:99999/v1" }},
		{"base_url", func(c *Config) { c.Upstreams[0].BaseURL = "file:///tmp" }},
		{"base_url", func(c *Config) { c.Upstreams[0].BaseURL = "http://u:p@host" }},
		{"timeout", func(c *Config) { c.Upstreams[0].Timeout = 0 }},
		{"weight", func(c *Config) { c.Upstreams[0].Weight = 0 }},
		{"priority", func(c *Config) { c.Upstreams[0].Priority = -1 }},
		{"models", func(c *Config) { c.Upstreams[0].Models = nil }},
		{"models", func(c *Config) { c.Upstreams[0].Models = []string{" "} }},
		{"strategy", func(c *Config) { c.Routing.Strategy = "random" }},
		{"max_attempts", func(c *Config) { c.Routing.MaxAttempts = 0 }},
		{"ewma_alpha", func(c *Config) { c.Routing.EWMAAlpha = math.NaN() }},
		{"ewma_alpha", func(c *Config) { c.Routing.EWMAAlpha = 1.1 }},
		{"ewma_floor_ms", func(c *Config) { c.Routing.EWMAFloorMS = 0 }},
		{"ewma_floor_ms", func(c *Config) { c.Routing.EWMAFloorMS = math.Inf(1) }},
		{"window", func(c *Config) { c.CircuitBreaker.Window = time.Nanosecond }},
		{"buckets", func(c *Config) { c.CircuitBreaker.Buckets = 0 }},
		{"min_requests", func(c *Config) { c.CircuitBreaker.MinRequests = -1 }},
		{"failure_rate_threshold", func(c *Config) { c.CircuitBreaker.FailureRateThreshold = 0 }},
		{"failure_rate_threshold", func(c *Config) { c.CircuitBreaker.FailureRateThreshold = 1.01 }},
		{"consecutive_failures", func(c *Config) { c.CircuitBreaker.ConsecutiveFailures = 0 }},
		{"open_timeout", func(c *Config) { c.CircuitBreaker.OpenTimeout = -1 }},
		{"half_open_max_probes", func(c *Config) { c.CircuitBreaker.HalfOpenMaxProbes = 0 }},
		{"half_open_success_threshold", func(c *Config) { c.CircuitBreaker.HalfOpenSuccessThreshold = 0 }},
		{"slow_call_threshold", func(c *Config) { c.CircuitBreaker.SlowCallThreshold = -1 }},
		{"max_entries", func(c *Config) { c.Cache.MaxEntries = 0 }},
		{"max_bytes", func(c *Config) { c.Cache.MaxBytes = -1 }},
		{"default_ttl", func(c *Config) { c.Cache.DefaultTTL = 0 }},
	} {
		t.Run(tc.field, func(t *testing.T) {
			c := example(t)
			tc.change(c)
			if err := c.Validate(); err == nil || !strings.Contains(err.Error(), tc.field) {
				t.Fatalf("want %s, got %v", tc.field, err)
			}
		})
	}
}

func TestM1YAMLDefaultsAndExplicitValues(t *testing.T) {
	exampleConfig := example(t)
	raw, err := os.ReadFile("../../configs/gateway.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	prefix, _, _ := strings.Cut(string(raw), "routing:")
	_, upstreams, _ := strings.Cut(string(raw), "upstreams:")
	first, _, _ := strings.Cut(upstreams, "  - name: backup")
	path := filepath.Join(t.TempDir(), "m1.yaml")
	load := func(sections string) (*Config, error) {
		if err := os.WriteFile(path, []byte(prefix+sections+"upstreams:"+first), 0600); err != nil {
			t.Fatal(err)
		}
		return Load(path)
	}
	m1, err := load("")
	if err != nil {
		t.Fatal(err)
	}
	if len(m1.Upstreams) != 1 || m1.Routing != exampleConfig.Routing || m1.Cache != exampleConfig.Cache || m1.CircuitBreaker != exampleConfig.CircuitBreaker || !*m1.Proxy.AllowMockHeaders {
		t.Fatal(m1)
	}
	c, err := load("proxy: {allow_mock_headers: false}\ncache: {enabled: false, require_zero_temp: false}\ncircuit_breaker: {enabled: false}\nrouting: {strategy: weighted_rr, ewma_alpha: 1}\n")
	if err != nil || *c.Proxy.AllowMockHeaders || c.Cache.Enabled || c.Cache.RequireZeroTemp || c.CircuitBreaker.Enabled || c.Cache.MaxEntries != 1024 || c.Routing.MaxAttempts != 2 || c.Routing.Strategy != "weighted_rr" {
		t.Fatal(c, err)
	}
	for _, invalid := range []string{"routing: {max_attempts: 0}", "cache: {enabled: false, max_bytes: 0}", "circuit_breaker: {enabled: false, buckets: 0}", "proxy: {bad_key: true}"} {
		if _, err := load(invalid + "\n"); err == nil {
			t.Fatal(invalid)
		}
	}
}
