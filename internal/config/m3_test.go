package config

import (
	"github.com/fluxgate/fluxgate/internal/ledger"
	"testing"
	"time"
)

func TestM3Validation(t *testing.T) {
	c := example(t)
	if c.Auth.Enabled || c.Auth.CacheTTL != 10*time.Second || c.Redis.Addr != "" || c.RateLimit.DegradeMode != "local_fallback" || c.Ledger != ledger.DefaultFlushConfig() {
		t.Fatal("unsafe defaults")
	}
	for _, edit := range []func(*Config){
		func(c *Config) { c.Auth.CacheTTL = 0 },
		func(c *Config) { c.RateLimit.DegradeMode = "bad" },
		func(c *Config) { c.Ledger.QueueSize = 0 },
		func(c *Config) { c.Pricing.DefaultMaxTokens = 0 },
		func(c *Config) { c.Redis.Addr = "localhost:16379"; c.Redis.Timeout = 0 },
	} {
		bad := *c
		bad.Auth.Enabled = true
		edit(&bad)
		if bad.Validate() == nil {
			t.Fatal("invalid M3 options accepted")
		}
	}
}
