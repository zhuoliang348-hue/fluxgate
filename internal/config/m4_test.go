package config

import (
	"testing"
	"time"
)

func TestBatchDefaultsAndValidation(t *testing.T) {
	c := example(t)
	if c.Batch != (BatchConfig{MaxActiveItemsPerTenant: 5000, MaxItems: 1000, DefaultMaxRetries: 3}) || c.Worker != Defaults().Worker || c.Worker.Concurrency != 4 || c.Worker.LeaseTTL != 30*time.Second {
		t.Fatal(c.Batch, c.Worker)
	}
	c.Batch.Enabled = true
	for _, change := range []func(*Config){
		func(c *Config) { c.Batch.MaxItems = 0 }, func(c *Config) { c.Batch.DefaultMaxRetries = 0 },
		func(c *Config) { c.Worker.Concurrency = 0 }, func(c *Config) { c.Worker.LeaseTTL = time.Nanosecond },
		func(c *Config) { c.Worker.PromoteInterval = 0 }, func(c *Config) { c.Worker.ReclaimInterval = 0 },
		func(c *Config) { c.Worker.BackoffBase = 0 }, func(c *Config) { c.Worker.BackoffMax = time.Millisecond },
		func(c *Config) { c.Worker.ShutdownTimeout = -1 },
	} {
		copy := *c
		change(&copy)
		if copy.Validate() == nil {
			t.Fatal(copy.Batch, copy.Worker)
		}
	}
}
