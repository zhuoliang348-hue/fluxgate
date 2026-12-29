// Package router schedules healthy upstreams independently per model and priority.
package router

import (
	"maps"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/circuitbreaker"
	"github.com/fluxgate/fluxgate/internal/config"
)

// Upstream is shared by all models served by the same endpoint.
type Upstream struct {
	Config   config.UpstreamConfig
	Provider adapter.Provider
	Breaker  *circuitbreaker.Breaker
	*latency
}

type latency struct {
	mu        sync.Mutex
	latencyMS float64
	sampled   bool
}

func (u *Upstream) EWMA() (float64, bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.latencyMS, u.sampled
}

// Lease owns exactly one breaker reservation. Finish must be called on
// every path, including cancellation and errors before the first frame.
type Lease struct {
	Upstream *Upstream
	ticket   *circuitbreaker.Ticket
	alpha    float64
	once     sync.Once
}

func (l *Lease) Finish(outcome circuitbreaker.Outcome, latency time.Duration) {
	l.once.Do(func() {
		u := l.Upstream
		if outcome == circuitbreaker.OutcomeSuccess {
			sample := float64(latency) / float64(time.Millisecond)
			u.mu.Lock()
			if u.sampled {
				sample = l.alpha*sample + (1-l.alpha)*u.latencyMS
			}
			u.latencyMS, u.sampled = sample, true
			u.mu.Unlock()
		}
		l.ticket.Finish(outcome)
	})
}

type Router struct {
	cfg      config.RoutingConfig
	models   map[string][]*group
	breakers map[string]*circuitbreaker.Breaker
	byName   map[string]*Upstream
}

type group struct {
	mu      sync.Mutex
	nodes   []node
	samples []float64 // scratch space protected by mu
}

// Scores belong to a model group, so routing one model never consumes
// another model's share of a multi-model endpoint.
type node struct {
	up              *Upstream
	current, weight float64
	eligible, cold  bool
}

func New(cfg config.RoutingConfig, upstreams []*Upstream) *Router {
	r := &Router{cfg: cfg, byName: make(map[string]*Upstream), models: make(map[string][]*group), breakers: make(map[string]*circuitbreaker.Breaker)}
	sorted := slices.Clone(upstreams)
	slices.SortStableFunc(sorted, func(a, b *Upstream) int { return a.Config.Priority - b.Config.Priority })
	for _, u := range sorted {
		if u.latency == nil {
			u.latency = new(latency)
		}
		r.byName[u.Config.Name] = u
		r.breakers[u.Config.Name] = u.Breaker
		seen := make(map[string]bool)
		for _, m := range u.Config.Models {
			if seen[m] {
				continue
			}
			seen[m] = true
			groups := r.models[m]
			if len(groups) == 0 || groups[len(groups)-1].nodes[0].up.Config.Priority != u.Config.Priority {
				groups = append(groups, new(group))
				r.models[m] = groups
			}
			g := groups[len(groups)-1]
			g.nodes = append(g.nodes, node{up: u})
		}
	}
	return r
}

// Breakers returns one live handle per upstream, independent of model count.
func (r *Router) Breakers() map[string]*circuitbreaker.Breaker {
	return maps.Clone(r.breakers)
}

func (r *Router) Models() []string {
	names := make([]string, 0, len(r.models))
	for model := range r.models {
		names = append(names, model)
	}
	slices.Sort(names)
	return names
}

func (r *Router) Select(model string, exclude map[string]struct{}) (*Lease, error) {
	groups, ok := r.models[model]
	if !ok {
		return nil, adapter.NewError(404, "invalid_request_error", "model_not_found", "Model not configured")
	}
	for _, g := range groups {
		if l := g.selectLease(r.cfg, exclude); l != nil {
			return l, nil
		}
	}
	return nil, adapter.NewError(503, "server_error", "all_upstreams_unavailable", "All upstreams are temporarily unavailable")
}

func (g *group) selectLease(cfg config.RoutingConfig, exclude map[string]struct{}) *Lease {
	// A primary with a lower-priority backup needs no group scheduling.
	if len(g.nodes) == 1 {
		up := g.nodes[0].up
		if _, skip := exclude[up.Config.Name]; skip {
			return nil
		}
		ticket, err := up.Breaker.Allow()
		if err != nil {
			return nil
		}
		return &Lease{Upstream: up, ticket: ticket, alpha: cfg.EWMAAlpha}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.samples = g.samples[:0]
	ewma := cfg.Strategy == "ewma"
	cold := false
	for i := range g.nodes {
		n := &g.nodes[i]
		n.eligible = false
		if _, skip := exclude[n.up.Config.Name]; skip {
			continue
		}
		state, ok := n.up.Breaker.Availability()
		n.eligible = ok
		if !n.eligible {
			continue
		}
		n.weight = float64(n.up.Config.Weight)
		if ewma {
			ms, measured := n.up.EWMA()
			n.cold = !measured || state == circuitbreaker.HalfOpen
			if n.cold {
				cold = true
				continue
			}
			g.samples = append(g.samples, ms)
			n.weight = effective(n.weight, ms, cfg.EWMAFloorMS)
		}
	}
	if cold {
		baseline := cfg.EWMAFloorMS
		if k := len(g.samples); k > 0 {
			slices.Sort(g.samples)
			baseline = (g.samples[(k-1)/2] + g.samples[k/2]) / 2
		}
		for i := range g.nodes {
			n := &g.nodes[i]
			if n.eligible && n.cold {
				n.weight = effective(n.weight, baseline, cfg.EWMAFloorMS)
			}
		}
	}
	// Commit credit only after reserving the winning ticket.
	for {
		var total float64
		for i := range g.nodes {
			if n := &g.nodes[i]; n.eligible {
				total += n.weight
			}
		}
		if total == 0 {
			return nil
		}
		// Weighted RR uses the configured integer weights directly. For
		// EWMA, normalize time-varying weights to one request of credit.
		scale := 1.0
		if ewma {
			scale = total
		}
		var best *node
		for i := range g.nodes {
			n := &g.nodes[i]
			if n.eligible && (best == nil || n.current+n.weight/scale > best.current+best.weight/scale) {
				best = n
			}
		}
		ticket, err := best.up.Breaker.Allow()
		if err != nil {
			// Another model may have taken the last probe between scan and Allow.
			best.eligible = false
			continue
		}
		for i := range g.nodes {
			if n := &g.nodes[i]; n.eligible {
				n.current += n.weight / scale
			}
		}
		best.current -= total / scale
		return &Lease{Upstream: best.up, ticket: ticket, alpha: cfg.EWMAAlpha}
	}
}

func effective(weight, ms, floor float64) float64 {
	// Bound only pathological floating-point overflow from subnormal floors.
	return min(weight/math.Max(ms, floor), 1e280)
}
