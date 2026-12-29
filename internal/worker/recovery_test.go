package worker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/batch"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/queue"
)

func TestRecoverBetweenNackAndSQL(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	b := f.create(request, 3)
	f.enqueue(b)
	_, lease := f.claim()
	if _, _, err := f.Store.Start(ctx, b.ID, 0, 1, lease.Token); err != nil {
		t.Fatal(err)
	}
	cause := queue.Failure{Message: "bad input", Code: "invalid", StatusCode: 400, Upstream: "p"}
	if state, err := f.Queue.NackFailure(ctx, lease, cause, 0); err != nil || state != queue.Dead {
		t.Fatal(state, err)
	}
	f.repair(ctx, "")
	i, err := f.Store.Item(ctx, b.ID, 0)
	if err != nil || i.Status != batch.Failed || i.StatusCode != 400 || i.ErrorCode != "invalid" || i.Upstream != "p" || i.ErrorMessage != "bad input" || i.BillingPending {
		t.Fatal(i, err)
	}
}

type cancelReserve struct {
	ledger.Store
	cancel func()
}

func (s cancelReserve) ReserveWithTTL(ctx context.Context, id, tenant, key, model string, estimate int64, ttl time.Duration) (ledger.Result, error) {
	result, err := s.Store.ReserveWithTTL(ctx, id, tenant, key, model, estimate, ttl)
	s.cancel()
	return result, err
}

func TestCancellationDuringReserve(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	b := f.create(request, 2)
	f.enqueue(b)
	f.Ledger = cancelReserve{f.Ledger, func() {
		if _, won, err := f.Store.Cancel(ctx, b.ID); err != nil || !won {
			t.Fatal(won, err)
		}
	}}
	f.run()
	f.repair(ctx, "")
	if task, err := f.Queue.InspectTask(ctx, b.Task(0).ID); err != nil || task.State != "completed" {
		t.Fatal(task, err)
	}
	bal, err := f.Ledger.GetTenantBalance(ctx, "tenant")
	if err != nil || bal.ReservedMicros != 0 || bal.BalanceMicros != 10000 || bal.UsageEventCount != 1 || f.p.calls.Load() != 0 {
		t.Fatal(bal, err)
	}
}

func TestOutboxAndBillingErrors(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	b := f.create(request, 2)
	if got := f.repair(canceled, "cursor"); got != "cursor" {
		t.Fatal(got)
	}
	if err := f.reconcile(ctx, batch.Ref{BatchID: "unknown", BillingPending: true}); !errors.Is(err, batch.ErrNotFound) {
		t.Fatal(err)
	}
	if err := f.reconcile(ctx, batch.Ref{BatchID: b.ID, Index: 1, BillingPending: true}); !errors.Is(err, batch.ErrNotFound) {
		t.Fatal(err)
	}
	if err := f.reconcile(ctx, batch.Ref{BatchID: "unknown"}); !errors.Is(err, batch.ErrNotFound) {
		t.Fatal(err)
	}
	i, err := f.Store.Item(ctx, b.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if e := f.reserve(canceled, b, i, &adapter.ChatRequest{}); e == nil || e.Code != "reserve_failed" {
		t.Fatal(e)
	}
	i.BillingPending = true
	i.Status = batch.Completed
	i.Response = []byte("invalid")
	if err := f.bill(ctx, b, i); err == nil {
		t.Fatal("corrupt result")
	}
	i.Response = []byte(`{"usage":{"prompt_tokens":1}}`)
	if err := f.bill(ctx, b, i); !errors.Is(err, ledger.ErrNotFound) {
		t.Fatal(err)
	}
	i.Request = []byte("bad")
	if err := f.bill(ctx, b, i); err == nil {
		t.Fatal("corrupt request")
	}
	i.Request = []byte(`{"max_tokens":0}`)
	if err := f.bill(ctx, b, i); !errors.Is(err, ledger.ErrInvalid) {
		t.Fatal(err)
	}
	i.Status = batch.Failed
	if err := f.bill(canceled, b, i); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
