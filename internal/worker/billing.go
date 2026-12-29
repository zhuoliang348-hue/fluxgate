package worker

import (
	"context"
	"encoding/json/v2"
	"errors"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/batch"
	"github.com/fluxgate/fluxgate/internal/ledger"
)

// Retain one reservation over retries. Refunding a transient error would
// permanently close the M3 receipt before the next attempt.
func (r *Runner) reserve(ctx context.Context, b batch.Batch, i batch.Item, req *adapter.ChatRequest) *adapter.ProviderError {
	if r.Ledger == nil {
		return adapter.NewError(503, "server_error", "ledger_unavailable", "Billing unavailable")
	}
	_, estimate, err := r.Config.Pricing.Estimate(req)
	if err != nil {
		return adapter.NewError(400, "invalid_request_error", "invalid_max_tokens", "Invalid max_tokens")
	}
	res, err := r.Ledger.ReserveWithTTL(ctx, i.RequestID, b.TenantID, b.KeyID, i.Model, estimate, r.Config.Ledger.BatchReservationTTL)
	if errors.Is(err, ledger.ErrInsufficientQuota) {
		return adapter.NewError(402, "payment_required", "insufficient_quota", "Insufficient balance")
	}
	if err != nil || !res.Reserved {
		return adapter.NewError(503, "server_error", "reserve_failed", "Reservation failed")
	}
	// Cancellation can win while the RPC is in flight.
	current, err := r.Store.Item(ctx, b.ID, i.Index)
	if err != nil {
		return adapter.AsProviderError(err)
	}
	if current.Status == batch.Canceled {
		_, err = r.Ledger.Refund(ctx, i.RequestID, "batch canceled")
		r.report(err)
		return adapter.NewError(499, "request_error", "canceled", "Batch canceled")
	}
	return nil
}

// Finish persists the billing intent before calling Control. Both the receipt
// and the usage event are keyed by request_id, so a restart can resume here.
func (r *Runner) bill(ctx context.Context, b batch.Batch, i batch.Item) error {
	if !i.BillingPending {
		return nil
	}
	if r.Ledger == nil {
		return errors.New("missing billing service")
	}
	var resp adapter.ChatResponse
	if i.Status == batch.Completed {
		if err := json.Unmarshal(i.Response, &resp); err != nil {
			return err
		}
	}
	var cost, prompt, completion, total int64
	if u := resp.Usage; u != nil {
		prompt, completion, total = int64(max(0, u.PromptTokens)), int64(max(0, u.CompletionTokens)), int64(max(0, u.TotalTokens))
	}
	if max(prompt, completion, total) > 0 {
		var req adapter.ChatRequest
		if err := json.Unmarshal(i.Request, &req); err != nil {
			return err
		}
		_, estimate, err := r.Config.Pricing.Estimate(&req)
		if err != nil {
			return err
		}
		receipt, err := r.Ledger.Settle(ctx, i.RequestID, i.CostMicros, prompt, completion)
		if err != nil {
			return err
		}
		if !receipt.Settled {
			return ledger.ErrConflict
		}
		cost = estimate - receipt.RefundedMicros + receipt.ExtraChargedMicros
	} else {
		_, err := r.Ledger.Refund(ctx, i.RequestID, "batch "+i.Status)
		if err != nil && !errors.Is(err, ledger.ErrNotFound) {
			return err
		}
	}
	status := i.StatusCode
	if i.Status == batch.Canceled {
		status = 499
	}
	event := &ledger.UsageEvent{RequestId: i.RequestID, TenantId: b.TenantID, KeyId: b.KeyID, Model: i.Model, Upstream: i.Upstream,
		StatusCode: int32(status), Attempts: int32(i.Attempts), CacheStatus: "BYPASS", PromptTokens: prompt, CompletionTokens: completion,
		TotalTokens: total, CostMicros: cost, ErrorCode: i.ErrorCode, CreatedAtUnixMs: i.UpdatedAt.UnixMilli()}
	inserted, err := r.Ledger.IngestUsageBatch(ctx, []*ledger.UsageEvent{event})
	if err != nil {
		return err
	}
	// Repair may replay the same receipt. Count only a newly persisted event.
	if inserted == 1 && r.Metrics != nil {
		r.Metrics.Charge(i.Model, cost)
	}
	return r.Store.Billed(ctx, b.ID, i.Index, cost)
}
