package worker

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/batch"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/ratelimit"
)

type policyEntry struct {
	key   ledger.Key
	until time.Time
}

type policyCache struct {
	mu         sync.Mutex
	entries    map[string]policyEntry
	generation uint64
	nextSweep  time.Time
}

func (r *Runner) policy(ctx context.Context, id string) (ledger.Key, error) {
	c := &r.policies
	now := time.Now()
	c.mu.Lock()
	gen := c.generation
	cached := c.entries[id]
	c.mu.Unlock()
	if now.Before(cached.until) {
		return cached.key, nil
	}
	k, err := r.Ledger.GetKeyPolicy(ctx, id)
	if err != nil {
		return ledger.Key{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if gen != c.generation {
		return k, nil
	}
	if c.entries == nil {
		c.entries = make(map[string]policyEntry)
	}
	if !now.Before(c.nextSweep) {
		for id, e := range c.entries {
			if !now.Before(e.until) {
				delete(c.entries, id)
			}
		}
		c.nextSweep = now.Add(r.Config.Auth.CacheTTL)
	}
	until := now.Add(r.Config.Auth.CacheTTL)
	if until.After(c.entries[id].until) {
		c.entries[id] = policyEntry{k, until}
	}
	return c.entries[id].key, nil
}

func scaled(limit int64, ratio float64) int64 {
	if limit == 0 {
		return 0
	}
	return max(1, int64(float64(limit)*ratio))
}

// One batch bucket per item attempt, one provider bucket per actual route.
// Earlier failed routes have no reported usage and release their token estimate.
type admission struct {
	estimate, actual int64
	batch, provider  ratelimit.Decision
	denied           *ratelimit.Decision
	reserved         bool
}

func (a *admission) begin(ctx context.Context, r *Runner, b batch.Batch, req *adapter.ChatRequest) *adapter.ProviderError {
	var err error
	a.estimate, _, err = r.Config.Pricing.Estimate(req)
	if err != nil {
		return adapter.NewError(400, "invalid_request_error", "invalid_max_tokens", "Invalid max_tokens")
	}
	if !r.Config.Auth.Enabled || b.KeyID == "" {
		return nil
	}
	k, err := r.policy(ctx, b.KeyID)
	if errors.Is(err, ledger.ErrNotFound) || err == nil && (k.Revoked || k.TenantID != b.TenantID || k.KeyID != b.KeyID) {
		return adapter.NewError(403, "permission_error", "api_key_revoked", "API key revoked")
	}
	if err != nil {
		return adapter.NewError(503, "server_error", "control_unavailable", "Key policy unavailable")
	}
	if len(k.AllowedModels) > 0 && !slices.Contains(k.AllowedModels, req.Model) {
		return adapter.NewError(403, "permission_error", "model_not_allowed", "Model not allowed")
	}
	if r.Limiter != nil {
		cfg := r.Config.Worker
		a.batch = r.Limiter.Consume(ctx, "batch:"+b.KeyID, scaled(k.RPMLimit, cfg.BatchRPMRatio), scaled(k.TPMLimit, cfg.BatchTPMRatio), a.estimate)
		if !a.batch.Allowed {
			a.denied = &a.batch
			return limited()
		}
	}
	return nil
}

func limited() *adapter.ProviderError {
	return adapter.NewError(429, "rate_limit_error", "rate_limit_exceeded", "Rate limit exceeded")
}

func (a *admission) upstream(ctx context.Context, r *Runner, u config.UpstreamConfig) *adapter.ProviderError {
	if r.Limiter == nil {
		return nil
	}
	r.report(r.Limiter.Reconcile(context.WithoutCancel(ctx), a.provider, 0))
	a.provider = r.Limiter.Consume(ctx, "upstream:"+u.Name, u.RPMLimit, u.TPMLimit, a.estimate)
	if !a.provider.Allowed {
		a.denied = &a.provider
		return limited()
	}
	return nil
}

func (a *admission) finish(ctx context.Context, r *Runner) {
	if r.Limiter != nil {
		r.report(r.Limiter.Reconcile(ctx, a.batch, a.actual))
		r.report(r.Limiter.Reconcile(ctx, a.provider, a.actual))
	}
}
