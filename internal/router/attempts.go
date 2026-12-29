package router

import (
	"context"
	"errors"
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/circuitbreaker"
	"github.com/fluxgate/fluxgate/internal/observability"
)

type Meta = AttemptInfo

type AttemptInfo struct {
	UpstreamModel string
	Upstream      string
	Attempts      int
}

func (r *Router) Complete(ctx context.Context, req *adapter.ChatRequest) (AttemptInfo, *adapter.ChatResponse, error) {
	return r.CompleteWithAdmission(ctx, req, nil)
}

// CompleteWithAdmission checks each selected route before dispatch. Local
// admission failures neither trip the breaker nor trigger provider failover.
func (r *Router) CompleteWithAdmission(ctx context.Context, req *adapter.ChatRequest, admit func(*Upstream) error) (AttemptInfo, *adapter.ChatResponse, error) {
	var admissionErr error
	var response *adapter.ChatResponse
	result, err := r.Attempts(ctx, r.cfg.MaxAttempts, req, func(lease *Lease, _ AttemptInfo) error {
		if admit != nil {
			admissionErr = admit(lease.Upstream)
			if admissionErr != nil {
				return nil
			}
		}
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
	if admissionErr != nil {
		return result, nil, admissionErr
	}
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
		meta.UpstreamModel = lease.Upstream.Config.UpstreamModel(req.Model)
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
		// A mapped alias can have independent credentials at its backup.
		// Preserve ordinary 4xx semantics for pass-through model names.
		mappedAuthFailure := e.StatusCode == 401 && lease.Upstream.Config.ModelMap[req.Model] != ""
		if !e.Retryable && !mappedAuthFailure {
			lease.Finish(circuitbreaker.OutcomeIgnored, 0)
			return meta, last
		}
		lease.Finish(circuitbreaker.OutcomeFailure, 0)
	}
	return meta, last
}
