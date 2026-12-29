package config

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestM6ProductionConfig(t *testing.T) {
	c := example(t)
	if c.Server.MaxHeaderBytes != 65536 || c.Worker.BatchRPMRatio != .5 || c.Worker.BatchTPMRatio != .5 || c.Batch.MaxActiveItemsPerTenant != 5000 || c.Ledger.ReservationTTL != 5*time.Minute || c.Ledger.BatchReservationTTL != 15*time.Minute || c.Ledger.ReaperInterval != 30*time.Second || c.Ledger.ReaperBatchSize != 100 {
		t.Fatal("production defaults")
	}
	c.Batch.MaxActiveItemsPerTenant = 0
	c.Server.MetricsListenAddr = "127.0.0.1:9888"
	c.Upstreams[0].ModelMap = map[string]string{"x": "y"}
	if err := c.Validate(); err != nil || c.Upstreams[0].UpstreamModel("x") != "y" || c.Upstreams[0].UpstreamModel("m") != "m" {
		t.Fatal(err)
	}
	for n, f := range []func(*Config){
		func(c *Config) { c.Control.AuthToken = "bad token" },
		func(c *Config) { c.Control.TLSCertFile = "cert" },
		func(c *Config) { c.Control.TLSCAFile = "ca" },
		func(c *Config) { c.Control.TLSEnabled = true; c.Control.TLSServerName = " a" },
		func(c *Config) { c.Batch.MaxActiveItemsPerTenant = -1 },
		func(c *Config) { c.Worker.BatchRPMRatio = 0 },
		func(c *Config) { c.Worker.BatchTPMRatio = 1.1 },
		func(c *Config) { c.Worker.BatchTPMRatio = math.NaN() },
		func(c *Config) { c.Ledger.ReaperBatchSize = 0 },
		func(c *Config) { c.Ledger.ReaperInterval = -1 },
		func(c *Config) { c.Ledger.ReservationTTL = 0 },
		func(c *Config) { c.Ledger.BatchReservationTTL = 0 },
		func(c *Config) { c.Server.MaxHeaderBytes = 0 },
		func(c *Config) { c.Server.MetricsListenAddr = c.Server.ListenAddr },
		func(c *Config) { c.Server.MetricsListenAddr = "noport" },
		func(c *Config) { c.Upstreams[0].ModelMap = map[string]string{"x": " "} },
		func(c *Config) { c.Upstreams[0].RPMLimit = -1 },
		func(c *Config) { c.Upstreams[0].TPMLimit = 1e10 + 1 },
	} {
		copy := *c
		copy.Upstreams = []UpstreamConfig{c.Upstreams[0]}
		f(&copy)
		if copy.Validate() == nil {
			t.Errorf("accepted invalid case %d", n)
		}
	}
	for _, key := range []string{"HOST", "CoNtEnT-lEnGtH", "Transfer-Encoding", "X:bad", " "} {
		c.Upstreams[0].ExtraHeaders = map[string]string{key: "x"}
		if c.Validate() == nil {
			t.Fatal(key)
		}
	}
}

func TestM6ScalarSecrets(t *testing.T) {
	t.Setenv("M6_VALUE", "one\nserver: {listen_addr: 'malicious'}\n# two")
	t.Setenv("M6_EMPTY", "")
	raw, err := os.ReadFile("../../configs/gateway.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	s := strings.Replace(string(raw), `api_key: ""`, `api_key: '${M6_VALUE}'
    extra_headers: {X-Foo: '${M6_EMPTY:-fallback}', X-Secret: 'v', X-Api-Key: 'v', Authorization: 'v', X-Token: 'v'}`, 1)
	path := filepath.Join(t.TempDir(), "secret.yaml")
	load := func(data string) (*Config, error) {
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		return Load(path)
	}
	c, err := load(s)
	if err != nil {
		t.Fatal(err)
	}
	u := c.Upstreams[0]
	if u.APIKey != os.Getenv("M6_VALUE") || u.ExtraHeaders["X-Foo"] != "fallback" {
		t.Fatal("unsafe expansion")
	}
	c.Control.AuthToken, c.Server.MetricsToken, c.Batch.WebhookSecret, c.Redis.Password = "a", "b", "c", "d"
	safe := c.Redacted()
	for _, v := range []string{safe.Control.AuthToken, safe.Server.MetricsToken, safe.Batch.WebhookSecret, safe.Redis.Password, safe.Upstreams[0].APIKey} {
		if v != "[REDACTED]" {
			t.Fatal("unmasked field")
		}
	}
	for k, v := range safe.Upstreams[0].ExtraHeaders {
		if k != "X-Foo" && (v != "[REDACTED]" || u.ExtraHeaders[k] != "v") {
			t.Fatal(k)
		}
	}
	if c.Upstreams[0].APIKey != u.APIKey || safe.Upstreams[0].ExtraHeaders["X-Foo"] != "fallback" {
		t.Fatal("redaction mutated config")
	}
	if _, err := load(s + "\nunknown: '${M6_UNSET_3472}'"); err == nil || !strings.Contains(err.Error(), "M6_UNSET_3472") || strings.Contains(err.Error(), "malicious") {
		t.Fatal(err)
	}
	if _, err := load(strings.Replace(s, "max_items: 1000", "max_items: '${M6_VALUE}'", 1)); err == nil || strings.Contains(err.Error(), "one") {
		t.Fatal(err)
	}
}
