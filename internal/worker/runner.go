// Package worker consumes batch jobs and repairs cross-store interruptions.
package worker

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/adapter/openai"
	"github.com/fluxgate/fluxgate/internal/batch"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/control"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/observability"
	"github.com/fluxgate/fluxgate/internal/queue"
	"github.com/fluxgate/fluxgate/internal/ratelimit"
	"github.com/fluxgate/fluxgate/internal/router"
	"github.com/fluxgate/fluxgate/internal/upstream"
	"github.com/fluxgate/fluxgate/internal/webhook"
	"go.opentelemetry.io/otel/trace"
)

type Runner struct {
	Limiter  *ratelimit.Limiter
	policies policyCache
	Metrics  *observability.Registry
	Tracing  *observability.Tracing
	ID       string
	Config   *config.Config
	Queue    *queue.Queue
	Store    batch.Store
	Router   *router.Router
	live     atomic.Pointer[router.Router]
	Ledger   ledger.Store
	Log      *slog.Logger
}

func (r *Runner) report(err error) {
	if err != nil && !errors.Is(err, context.Canceled) {
		r.Log.Warn("worker operation failed", "worker_id", r.ID, "error", err)
	}
}

// Run stops admission on cancellation, then grants the current leases a bounded
// drain period. Closing transports and clients is safe once it returns.
func (r *Runner) Run(ctx context.Context) error {
	if r.ID == "" || r.Config == nil || r.Queue == nil || r.Store == nil || r.Router == nil || r.Config.Auth.Enabled && r.Ledger == nil {
		return errors.New("missing worker dependencies")
	}
	cfg := r.Config.Worker
	if err := cfg.Validate(); err != nil {
		return err
	}
	if r.Log == nil {
		r.Log = slog.Default()
	}
	active, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	var wg sync.WaitGroup
	if store, ok := r.Ledger.(ledger.AdminStore); ok && r.Config.Control.SyncInterval > 0 {
		wg.Go(func() { r.watch(ctx, store) })
	}
	for range cfg.Concurrency {
		wg.Go(func() {
			for ctx.Err() == nil {
				t, l, err := r.Queue.Claim(ctx, r.ID, cfg.LeaseTTL)
				if err == nil && t != nil {
					r.report(r.execute(active, *t, l))
					continue
				}
				r.report(err)
				select {
				case <-ctx.Done():
					return
				case <-time.After(min(50*time.Millisecond, cfg.PromoteInterval)):
				}
			}
		})
	}
	wg.Go(func() {
		every(ctx, cfg.PromoteInterval, func() {
			_, err := r.Queue.Promote(ctx, 128)
			r.report(err)
		})
	})
	wg.Go(func() {
		var cursor string
		every(ctx, cfg.ReclaimInterval, func() {
			_, err := r.Queue.Reclaim(ctx, 128, queue.Backoff(1, cfg.BackoffBase, cfg.BackoffMax))
			r.report(err)
			if err == nil {
				cursor = r.repair(ctx, cursor)
			}
		})
	})
	<-ctx.Done()
	timer := time.AfterFunc(cfg.ShutdownTimeout, cancel)
	defer timer.Stop()
	wg.Wait()
	return active.Err()
}

func every(ctx context.Context, interval time.Duration, fn func()) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			fn()
		}
	}
}

func (r *Runner) heartbeat(ctx context.Context, l queue.Lease) (context.Context, func()) {
	task, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	ttl := r.Config.Worker.LeaseTTL
	go func() {
		defer close(done)
		every(task, ttl/3, func() {
			ok, err := r.Queue.Renew(task, l, ttl)
			if err != nil || !ok {
				cancel()
				r.report(err)
			}
		})
	}()
	return task, func() { cancel(); <-done }
}

// ReplayID identifies a new, auditable one-item batch. A failed item and its
// refunded request ID must never be reopened, even by operator replay.
func ReplayID(j batch.Job, generation int) string {
	return fmt.Sprintf("%s_r%d_%d", j.BatchID, j.Index, generation)
}

func (r *Runner) job(ctx context.Context, t queue.Task) (batch.Job, error) {
	var j batch.Job
	if json.Unmarshal([]byte(t.Payload), &j) != nil || batch.RequestID(j.BatchID, j.Index) != t.ID {
		return j, batch.ErrInvalid
	}
	if t.Generation == 0 {
		return j, nil
	}
	b, err := r.Store.Get(ctx, j.BatchID)
	if err != nil {
		return j, err
	}
	original, err := r.Store.Item(ctx, j.BatchID, j.Index)
	if err != nil {
		return j, err
	}
	if original.Status != batch.Failed {
		return j, batch.ErrInvalid
	}
	child := batch.Batch{ID: ReplayID(j, t.Generation), TenantID: b.TenantID, KeyID: b.KeyID, Priority: b.Priority, MaxRetries: b.MaxRetries}
	_, err = r.Store.Create(ctx, child, []batch.Item{original})
	return batch.Job{BatchID: child.ID}, err
}

func (r *Runner) execute(ctx context.Context, t queue.Task, l queue.Lease) (execErr error) {
	if r.Tracing != nil {
		var span trace.Span
		ctx, span = r.Tracing.Start(ctx, "worker.execute", trace.SpanKindConsumer)
		defer span.End()
		defer func() { observability.SpanError(span, execErr) }()
	}
	j, err := r.job(ctx, t)
	if errors.Is(err, batch.ErrInvalid) {
		_, err = r.Queue.Nack(ctx, l, err.Error(), false, 0)
		return err
	}
	if err != nil {
		return err
	}
	b, i, err := r.Store.Start(ctx, j.BatchID, j.Index, l.Attempt, l.Token)
	if err != nil {
		return err
	}
	if i.Terminal() {
		return r.ackTerminal(ctx, b, i, l)
	}
	task, stop := r.heartbeat(ctx, l)
	defer stop()
	var limits admission
	result, providerErr := r.call(task, b, i, &limits)
	if d := limits.denied; d != nil {
		stop()
		delay := time.Duration(min(d.RetryAfterMS, int64(time.Hour/time.Millisecond))) * time.Millisecond
		delay += queue.Backoff(1, r.Config.Worker.BackoffBase, min(r.Config.Worker.BackoffMax, time.Second))
		state, err := r.Queue.Defer(ctx, l, "rate_limited:"+d.Reason, delay)
		if err == nil && state == queue.Deferred && r.Metrics != nil {
			r.Metrics.RateLimitDeferrals.Inc()
		}
		return err
	}
	if task.Err() != nil {
		return task.Err()
	}
	// Re-check authority after arbitrary upstream latency. SQL also compares
	// tokens so a late writer cannot supersede a newer Start.
	ok, err := r.Queue.Renew(task, l, r.Config.Worker.LeaseTTL)
	if err != nil || !ok {
		return err
	}
	if providerErr != nil {
		if r.Tracing != nil {
			observability.SpanError(trace.SpanFromContext(ctx), providerErr)
		}
		// Cancellation may have won during Reserve or the upstream request.
		// A canceled item has no remaining work and must not enter the DLQ.
		current, err := r.Store.Item(task, b.ID, i.Index)
		if err != nil {
			return err
		}
		if current.Terminal() {
			return r.ackTerminal(task, b, current, l)
		}
		stop()
		cfg := r.Config.Worker
		failure := queue.Failure{Message: providerErr.Message, Code: providerErr.Code, StatusCode: providerErr.StatusCode, Upstream: result.Upstream, Retryable: providerErr.Retryable}
		outcome, err := r.Queue.NackFailure(ctx, l, failure, queue.Backoff(l.Attempt, cfg.BackoffBase, cfg.BackoffMax))
		if err != nil || outcome != queue.Dead {
			return err
		}
		result.Status = batch.Failed
		result.StatusCode, result.ErrorCode, result.ErrorMessage = providerErr.StatusCode, providerErr.Code, providerErr.Message
	}
	// Success renews through SQL and ledger RPCs. Webhook delivery uses
	// the drain context because ACK ends the lease.
	return r.commit(ctx, j, l, result)
}

func (r *Runner) ackTerminal(ctx context.Context, b batch.Batch, i batch.Item, l queue.Lease) error {
	if err := r.bill(ctx, b, i); err != nil {
		return err
	}
	_, err := r.Queue.Ack(ctx, l)
	return err
}

func (r *Runner) call(ctx context.Context, b batch.Batch, i batch.Item, limits *admission) (batch.Result, *adapter.ProviderError) {
	var req adapter.ChatRequest
	if err := json.Unmarshal(i.Request, &req); err != nil || req.Stream {
		return batch.Result{}, adapter.NewError(400, "invalid_request_error", "invalid_request", "Invalid stored request")
	}
	if err := limits.begin(ctx, r, b, &req); err != nil {
		return batch.Result{}, err
	}
	defer limits.finish(context.WithoutCancel(ctx), r)
	req.Headers = make(http.Header)
	req.Headers.Set("X-Request-ID", i.RequestID)
	meta, resp, err := r.routes().CompleteWithAdmission(ctx, &req, func(up *router.Upstream) error {
		if err := limits.upstream(ctx, r, up.Config); err != nil {
			return err
		}
		if b.KeyID != "" && !limits.reserved {
			if err := r.reserve(ctx, b, i, &req); err != nil {
				return err
			}
			limits.reserved = true
		}
		return nil
	})
	if resp != nil && resp.Usage != nil {
		u := resp.Usage
		limits.actual = int64(max(0, u.TotalTokens, u.PromptTokens+u.CompletionTokens))
	}
	result := batch.Result{Upstream: meta.Upstream}
	if err != nil {
		return result, adapter.AsProviderError(err)
	}
	if r.Metrics != nil && resp.Usage != nil {
		r.Metrics.Tokens(i.Model, meta.Upstream, *resp.Usage)
	}
	data, err := json.Marshal(resp)
	if err != nil {
		return result, adapter.AsProviderError(err)
	}
	result.Status, result.StatusCode, result.Response = batch.Completed, 200, data
	if b.KeyID != "" && resp.Usage != nil {
		result.CostMicros = r.Config.Pricing.Cost(i.Model, int64(resp.Usage.PromptTokens), int64(resp.Usage.CompletionTokens))
	}
	return result, nil
}

func (r *Runner) commit(ctx context.Context, j batch.Job, l queue.Lease, result batch.Result) error {
	b, done, err := r.Store.Finish(ctx, j.BatchID, j.Index, l.Token, result)
	if err != nil {
		return err
	}
	if done && b.WebhookURL != "" {
		defer func() { r.report(webhook.Deliver(ctx, r.Store, b, r.Config)) }()
	}
	if b.KeyID != "" {
		i, err := r.Store.Item(ctx, b.ID, j.Index)
		if err != nil {
			return err
		}
		if err := r.bill(ctx, b, i); err != nil {
			return err
		}
	}
	if result.Status == batch.Completed {
		_, err = r.Queue.Ack(ctx, l)
	}
	return err
}

func (r *Runner) routes() *router.Router {
	if live := r.live.Load(); live != nil {
		return live
	}
	return r.Router
}

func (r *Runner) watch(ctx context.Context, store ledger.AdminStore) {
	var clients []*openai.Client
	closeIdle := func() {
		for _, c := range clients {
			c.CloseIdleConnections()
		}
	}
	defer closeIdle()
	control.Watch(ctx, store, r.Config.Control.SyncInterval, func() {
		p := &r.policies
		p.mu.Lock()
		p.generation++
		clear(p.entries)
		p.mu.Unlock()
	}, func(list *pb.ListUpstreamsResponse) error {
		cfg := *r.Config
		var items []config.UpstreamConfig
		for _, u := range list.Upstreams {
			items = append(items, upstream.FromRecord(u))
		}
		resolved, err := config.ResolveUpstreams(items)
		if err != nil {
			return err
		}
		cfg.Upstreams = resolved
		next, fresh := router.ConfiguredWithReuse(&cfg, nil, openai.Options{}, r.routes())
		r.live.Store(next)
		if r.Metrics != nil {
			r.Metrics.UpdateTopology(next.Models(), next.Breakers())
		}
		closeIdle()
		clients = fresh
		return nil
	}, r.report)
}
