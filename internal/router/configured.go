package router

import (
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter/openai"
	"github.com/fluxgate/fluxgate/internal/circuitbreaker"
	"github.com/fluxgate/fluxgate/internal/config"
)

// Configured builds the same transport, scheduling and breaker stack for both data planes.
func Configured(c *config.Config, clock func() time.Time) (*Router, []*openai.Client) {
	return ConfiguredWithOptions(c, clock, openai.Options{})
}

func ConfiguredWithOptions(c *config.Config, clock func() time.Time, opts openai.Options) (*Router, []*openai.Client) {
	return ConfiguredWithReuse(c, clock, opts, nil)
}

// Reuse the live health and latency handles, including samples completed by
// requests that were admitted before a weight or model change.
func ConfiguredWithReuse(c *config.Config, clock func() time.Time, opts openai.Options, old *Router) (*Router, []*openai.Client) {
	var clients []*openai.Client
	var upstreams []*Upstream
	for _, u := range c.Upstreams {
		if !u.IsEnabled() {
			continue
		}
		client := openai.NewWithOptions(u, c.Transport, c.Proxy, opts)
		clients = append(clients, client)
		next := &Upstream{Config: u, Provider: client}
		if old != nil {
			if prev := old.byName[u.Name]; prev != nil && prev.Config.BaseURL == u.BaseURL {
				next.Breaker, next.latency = prev.Breaker, prev.latency
			}
		}
		if next.Breaker == nil {
			next.Breaker = circuitbreaker.New(c.CircuitBreaker, clock)
		}
		upstreams = append(upstreams, next)
	}
	return New(c.Routing, upstreams), clients
}

func (r *Router) Health(name string) (circuitbreaker.State, float64, bool) {
	if u := r.byName[name]; u != nil {
		ms, sampled := u.EWMA()
		return u.Breaker.Snapshot().State, ms, sampled
	}
	return "", 0, false
}
