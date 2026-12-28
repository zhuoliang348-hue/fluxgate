package router

import (
	"context"
	"errors"
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/circuitbreaker"
	"github.com/fluxgate/fluxgate/internal/observability"
)

type AttemptInfo struct {
	Upstream string
	Attempts int
}

func (r *Router) Complete(ctx context.Context, req *adapter.ChatRequest) (AttemptInfo, *adapter.ChatResponse, error) {
	var response *adapter.ChatResponse
	result, err := r.Attempts(ctx, r.cfg.MaxAttempts, req, func(lease *Lease, _ AttemptInfo) error {
		start := time.Now()
		var err error
		callCtx, span := observability.Upstream(ctx, lease.Upstream.Config.Name)
		defer span.End()
		response, err = lease.Upstream.Provider.ChatCompletion(callCtx, req)
		observability.SpanError(span, err)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil {
			lease.Finish(circuitbreaker.OutcomeSuccess, time.Since(start))
		}
		return err
	})
	return result, response, err
}

// A call returns an error only before commitment. Success and committed
// streams settle their leases themselves. Preserve the final real error
// if there is no distinct upstream to retry (including M1 single routes).
func (r *Router) Attempts(ctx context.Context, limit int, req *adapter.ChatRequest, call func(*Lease, AttemptInfo) error) (AttemptInfo, error) {
	var meta AttemptInfo
	var last error
	exclude := make(map[string]struct{})
	for meta.Attempts < limit {
		if err := ctx.Err(); err != nil {
			return meta, err
		}
		lease, err := r.Select(req.Model, exclude)
		if err != nil {
			if last != nil {
				return meta, last
			}
			return meta, err
		}
		meta.Upstream = lease.Upstream.Config.Name
		meta.Attempts++
		exclude[meta.Upstream] = struct{}{}
		// Also release a reserved probe if the provider panics and the
		// outer HTTP recovery middleware takes over. Finish is idempotent.
		defer lease.Finish(circuitbreaker.OutcomeIgnored, 0)
		last = call(lease, meta)
		if last == nil {
			return meta, nil
		}
		if ctx.Err() != nil || errors.Is(last, context.Canceled) {
			lease.Finish(circuitbreaker.OutcomeCanceled, 0)
			return meta, context.Canceled
		}
		e := adapter.AsProviderError(last)
		if !e.Retryable {
			lease.Finish(circuitbreaker.OutcomeIgnored, 0)
			return meta, last
		}
		lease.Finish(circuitbreaker.OutcomeFailure, 0)
	}
	return meta, last
}
