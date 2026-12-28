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
	var clients []*openai.Client
	var upstreams []*Upstream
	for _, u := range c.Upstreams {
		client := openai.NewWithOptions(u, c.Transport, c.Proxy, opts)
		clients = append(clients, client)
		upstreams = append(upstreams, &Upstream{Config: u, Provider: client, Breaker: circuitbreaker.New(c.CircuitBreaker, clock)})
	}
	return New(c.Routing, upstreams), clients
}
