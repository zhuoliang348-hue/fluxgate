package proxy

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/auth"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/control"
	"github.com/fluxgate/fluxgate/internal/httpapi"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/observability"
	"github.com/fluxgate/fluxgate/internal/ratelimit"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/trace"
)

type services struct {
	reservationTTL time.Duration
	redis          *redis.Client
	store          ledger.Store
	auth           *auth.Authenticator
	limiter        *ratelimit.Limiter
	pricing        ledger.Pricing
	usage          *ledger.Flusher
	log            *slog.Logger
}

func (s *Server) configure(c *config.Config, opts Options, log *slog.Logger) error {
	if !c.Auth.Enabled && c.Redis.Addr == "" {
		return nil
	}
	svc := &services{log: log, pricing: c.Pricing, store: opts.Store}
	svc.reservationTTL = c.Ledger.ReservationTTL
	for _, u := range c.Upstreams {
		svc.reservationTTL = max(svc.reservationTTL, u.Timeout)
	}
	var client *control.Client
	var err error
	if c.Auth.Enabled && svc.store == nil {
		client, err = control.NewClientWithOptions(c.Control.Addr, c.Control.Timeout, c.Control)
		if err != nil {
			return err
		}
		svc.store = client
	}
	var scripts redis.Scripter
	if c.Redis.Addr != "" {
		timeout := c.Redis.Timeout
		svc.redis = redis.NewClient(&redis.Options{Addr: c.Redis.Addr, Password: c.Redis.Password, MaxRetries: -1, DialerRetries: 1,
			DialTimeout: timeout, ReadTimeout: timeout, WriteTimeout: timeout, PoolTimeout: timeout, ContextTimeoutEnabled: true})
		scripts = svc.redis
	}
	if c.Auth.Enabled {
		svc.auth = auth.New(svc.store, c.Auth.CacheTTL, opts.Clock)
		svc.limiter = ratelimit.New(scripts, c.RateLimit.DegradeMode, c.Redis.Timeout, opts.Clock)
		svc.usage = ledger.NewFlusher(svc.store, c.Ledger)
	}
	s.services = svc
	s.closeServices = sync.OnceValue(func() error {
		var err error
		if svc.usage != nil {
			err = svc.usage.Shutdown(context.Background())
		}
		if client != nil {
			err = errors.Join(err, client.Close())
		}
		if svc.redis != nil {
			err = errors.Join(err, svc.redis.Close())
		}
		return err
	})
	return nil
}

func (s *Server) shutdownServices(ctx context.Context) error {
	if s.services == nil {
		return nil
	}
	done := make(chan error, 1)
	go func() { done <- s.closeServices() }()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-done:
		return err
	}
}

func (s *Server) protect(next http.HandlerFunc) http.HandlerFunc {
	if s.services == nil || s.services.auth == nil {
		return next
	}
	return func(w http.ResponseWriter, r *http.Request) {
		p, err := s.services.auth.Authenticate(r)
		if err != nil {
			switch {
			case errors.Is(err, auth.ErrInvalid):
				fail(w, r, adapter.NewError(401, "authentication_error", "invalid_api_key", "Invalid API key"))
			case errors.Is(err, auth.ErrRevoked):
				fail(w, r, adapter.NewError(403, "permission_error", "api_key_revoked", "API key revoked"))
			default:
				fail(w, r, unavailable())
			}
			return
		}
		observability.RequestMetrics(r.Context()).TenantID = p.TenantID
		next(w, r.WithContext(auth.WithPrincipal(r.Context(), p)))
	}
}

func unavailable() error {
	return adapter.NewError(503, "server_error", "control_unavailable", "Control service unavailable")
}

func (s *Server) listModels(w http.ResponseWriter, r *http.Request) {
	p, _ := auth.FromContext(r.Context())
	var models []string
	for _, model := range s.models {
		if p.Allows(model) {
			models = append(models, model)
		}
	}
	httpapi.WriteModels(w, models)
}

// A charge belongs to one HTTP request. Only the shared loader's owner
// reserves upstream funds. Every admitted caller emits its own usage event.
type charge struct {
	promptTokensEst int64
	metrics         *observability.Registry
	svc             *services
	principal       auth.Principal
	id, model       string
	start           time.Time
	estimate        int64
	decision        ratelimit.Decision
	reserved        bool
	usage           adapter.Usage
}

func (s *Server) begin(w http.ResponseWriter, r *http.Request, req *adapter.ChatRequest) (*charge, error) {
	p, ok := auth.FromContext(r.Context())
	if !ok {
		return nil, nil
	}
	if !p.Allows(req.Model) {
		return nil, adapter.NewError(403, "permission_error", "model_not_allowed", "Model not allowed")
	}
	svc := s.services
	tokens, estimate, err := svc.pricing.Estimate(req)
	if err != nil {
		return nil, adapter.NewError(400, "invalid_request_error", "invalid_max_tokens", "Invalid max_tokens")
	}
	d := svc.limiter.Consume(r.Context(), p.KeyID, p.RPMLimit, p.TPMLimit, tokens)
	if !d.Allowed {
		observability.RequestMetrics(r.Context()).Rejection = d.Reason
		h := w.Header()
		h.Set("Retry-After", strconv.FormatInt(max(1, (d.RetryAfterMS+999)/1000), 10))
		h.Set("X-RateLimit-Remaining-Requests", strconv.FormatInt(d.RemainingRequests, 10))
		h.Set("X-RateLimit-Remaining-Tokens", strconv.FormatInt(d.RemainingTokens, 10))
		return nil, adapter.NewError(429, "rate_limit_error", "rate_limit_exceeded", "Rate limit exceeded: "+d.Reason)
	}
	// A caller-controlled trace ID must never permit free replay of a paid request.
	id := observability.RequestID(r.Context())
	if r.Header.Get("X-Request-ID") != "" {
		id = rand.Text()
	}
	w.Header().Set("X-FluxGate-Usage-ID", id)
	return &charge{promptTokensEst: ledger.EstimatePromptTokens(req), metrics: s.metrics, svc: svc, principal: p, id: id, model: req.Model, start: observability.RequestMetrics(r.Context()).StartedAt(), estimate: estimate, decision: d}, nil
}

func (c *charge) reserve(ctx context.Context) error {
	if c == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Cancellation after a committed reserve must not strand the debit.
	res, err := c.svc.store.ReserveWithTTL(context.WithoutCancel(ctx), c.id, c.principal.TenantID, c.principal.KeyID, c.model, c.estimate, c.svc.reservationTTL)
	if errors.Is(err, ledger.ErrInsufficientQuota) {
		return adapter.NewError(402, "payment_required", "insufficient_quota", "Insufficient balance")
	}
	if err != nil {
		// Transport failure can hide a committed transaction. Refund by the same
		// server-generated ID even when the reserve response never arrived.
		c.reserved = !errors.Is(err, ledger.ErrConflict)
		return unavailable()
	}
	c.reserved = res.Reserved
	if !res.Reserved {
		return unavailable()
	}
	return nil
}

func (c *charge) finish(parent context.Context, m *observability.Metrics) {
	if c == nil {
		return
	}
	ctx := context.WithoutCancel(parent)
	var actual int64
	var pending func(context.Context, *ledger.UsageEvent) error
	if c.reserved {
		if m.Stream {
			c.usage = m.Usage
		}
		m.Usage = c.usage
		prompt, completion := int64(max(0, c.usage.PromptTokens)), int64(max(0, c.usage.CompletionTokens))
		actual = max(int64(c.usage.TotalTokens), prompt, completion, prompt+completion)
		estimated := actual == 0 && m.Stream && m.StreamOutputBytes > 0
		if estimated {
			prompt, completion = c.promptTokensEst, ledger.EstimateCompletionTokens(m.StreamOutputBytes)
			actual = prompt + completion
			m.Usage = adapter.Usage{PromptTokens: int(prompt), CompletionTokens: int(completion), TotalTokens: int(actual)}
			m.UsageEstimated = true
		}
		finalize := func(ctx context.Context) (int64, error) {
			if actual == 0 {
				_, err := c.svc.store.Refund(ctx, c.id, "no usage")
				if errors.Is(err, ledger.ErrNotFound) {
					return 0, nil
				}
				return 0, err
			}
			cost := c.svc.pricing.Cost(c.model, prompt, completion)
			res, err := c.svc.store.Settle(ctx, c.id, cost, prompt, completion)
			if err != nil {
				return 0, err
			}
			if !res.Settled {
				return 0, ledger.ErrConflict
			}
			if estimated {
				c.metrics.EstimatedSettlements.Inc()
			}
			return c.estimate - res.RefundedMicros + res.ExtraChargedMicros, nil
		}
		var err error
		m.CostMicros, err = finalize(ctx)
		if err != nil {
			c.svc.log.Warn("retrying quota finalization", "request_id", c.id)
			parentSpan := trace.SpanFromContext(parent)
			pending = func(ctx context.Context, e *ledger.UsageEvent) error {
				retryCtx := trace.ContextWithSpan(ctx, parentSpan)
				cost, err := finalize(retryCtx)
				if err == nil {
					c.metrics.Charge(c.model, cost)
				}
				e.CostMicros = cost
				return err
			}
		}
	}
	if err := c.svc.limiter.Reconcile(ctx, c.decision, actual); err != nil {
		c.svc.log.Warn("token reconciliation failed", "request_id", c.id)
	}
	usage := m.Usage
	e := &ledger.UsageEvent{RequestId: c.id, TenantId: c.principal.TenantID, KeyId: c.principal.KeyID,
		Model: c.model, Upstream: m.Upstream, Stream: m.Stream, StatusCode: int32(m.Status), Attempts: int32(m.Attempts),
		CacheStatus: m.CacheStatus, PromptTokens: int64(max(0, usage.PromptTokens)), CompletionTokens: int64(max(0, usage.CompletionTokens)),
		TotalTokens: int64(max(0, usage.TotalTokens)), CostMicros: m.CostMicros, TtftMs: m.TTFT.Milliseconds(),
		TotalMs: time.Since(c.start).Milliseconds(), ErrorCode: m.Error, CreatedAtUnixMs: c.start.UnixMilli()}
	if err := c.svc.usage.EnqueuePending(ctx, e, pending); err != nil {
		c.svc.log.Error("usage enqueue failed", "request_id", c.id, "error", err)
	}
}
