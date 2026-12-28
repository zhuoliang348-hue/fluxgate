package worker

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/batch"
	"github.com/fluxgate/fluxgate/internal/circuitbreaker"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/queue"
	"github.com/fluxgate/fluxgate/internal/router"
	"github.com/redis/go-redis/v9"
	"go.uber.org/goleak"
)

type provider struct {
	adapter.Provider
	call  func(context.Context) (*adapter.ChatResponse, error)
	calls atomic.Int32
}

func (p *provider) ChatCompletion(ctx context.Context, req *adapter.ChatRequest) (*adapter.ChatResponse, error) {
	p.calls.Add(1)
	return p.call(ctx)
}

type fixture struct {
	*Runner
	t   *testing.T
	p   *provider
	now atomic.Int64
}

func setup(t *testing.T) *fixture {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	cfg := config.Defaults()
	cfg.Auth.Enabled = true
	cfg.Worker.Concurrency = 1
	cfg.Worker.LeaseTTL = 150 * time.Millisecond
	cfg.Worker.PromoteInterval = 5 * time.Millisecond
	cfg.Worker.ReclaimInterval = 20 * time.Millisecond
	cfg.Worker.BackoffBase = time.Millisecond
	db := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr(), MaxRetries: -1})
	t.Cleanup(func() { db.Close() })
	account := ledger.NewMemStore()
	if err := account.SeedKey(t.Context(), strings.Repeat("a", 64), ledger.Key{TenantID: "tenant", KeyID: "key", BalanceMicros: 10000}); err != nil {
		t.Fatal(err)
	}
	p := &provider{call: func(context.Context) (*adapter.ChatResponse, error) {
		return &adapter.ChatResponse{ID: "done", Usage: &adapter.Usage{PromptTokens: 1, CompletionTokens: 3, TotalTokens: 4}}, nil
	}}
	f := &fixture{p: p, t: t, Runner: &Runner{ID: "worker", Config: &cfg, Store: batch.NewMemStore(), Ledger: account, Log: slog.New(slog.DiscardHandler)}}
	f.Queue = queue.New(db, queue.Options{Clock: func() time.Time { return time.UnixMilli(f.now.Load()) }})
	f.Router = router.New(cfg.Routing, []*router.Upstream{{Config: config.UpstreamConfig{Name: "p", Models: []string{"m"}, Weight: 1},
		Provider: p, Breaker: circuitbreaker.New(cfg.CircuitBreaker, nil)}})
	return f
}

const request = `{"model":"m","messages":[{"role":"user","content":"hi"}],"max_tokens":8}`

func (f *fixture) create(data string, maxRetries int) batch.Batch {
	f.t.Helper()
	b, err := f.Store.Create(f.t.Context(), batch.Batch{TenantID: "tenant", KeyID: "key", Priority: "default", MaxRetries: maxRetries}, []batch.Item{{Model: "m", Request: []byte(data)}})
	if err != nil {
		f.t.Fatal(err)
	}
	return b
}

func (f *fixture) enqueue(b batch.Batch) {
	f.t.Helper()
	if _, err := f.Queue.Enqueue(f.t.Context(), b.Task(0), 0); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) claim() (queue.Task, queue.Lease) {
	f.t.Helper()
	task, l, err := f.Queue.Claim(f.t.Context(), f.ID, f.Config.Worker.LeaseTTL)
	if err != nil || task == nil {
		f.t.Fatal(task, err)
	}
	return *task, l
}

func (f *fixture) run() {
	f.t.Helper()
	task, l := f.claim()
	if err := f.execute(f.t.Context(), task, l); err != nil {
		f.t.Fatal(err)
	}
}

func TestRunnerAndRepair(t *testing.T) {
	f := setup(t)
	b := f.create(request, 3)
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- f.Run(ctx) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		task, err := f.Queue.InspectTask(ctx, b.Task(0).ID)
		if err == nil && task.State == "completed" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(task, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if f.p.calls.Load() != 1 {
		t.Fatal("missing enqueue not repaired")
	}
}

func TestTransientAndReplay(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	b := f.create(request, 2)
	f.enqueue(b)
	success := f.p.call
	f.p.call = func(context.Context) (*adapter.ChatResponse, error) {
		return nil, adapter.NewError(500, "server", "bad", "failed")
	}
	f.run()
	bal, err := f.Ledger.GetTenantBalance(ctx, "tenant")
	if err != nil || bal.ReservedMicros == 0 || bal.UsageEventCount != 0 {
		t.Fatal(bal, err)
	}
	f.now.Add(1000)
	if n, err := f.Queue.Promote(ctx, 2); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	f.run()
	item, err := f.Store.Item(ctx, b.ID, 0)
	if err != nil || item.Status != batch.Failed || item.ErrorCode != "bad" || item.Attempts != 2 {
		t.Fatal(item, err)
	}
	f.p.call = success
	if ok, err := f.Queue.ReplayDLQ(ctx, b.Task(0).ID); err != nil || !ok {
		t.Fatal(ok, err)
	}
	f.run()
	bal, err = f.Ledger.GetTenantBalance(ctx, "tenant")
	if err != nil || bal.ReservedMicros != 0 || bal.TotalSettledMicros != 7 || bal.UsageEventCount != 2 {
		t.Fatal(bal, err)
	}
}

func TestNonRetryableAndInvalid(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	f.p.call = func(context.Context) (*adapter.ChatResponse, error) {
		return nil, adapter.NewError(400, "bad", "invalid", "failed")
	}
	for _, tc := range []struct{ data, code string }{
		{request, "invalid"},
		{strings.Replace(request, ":8", ":99999", 1), "insufficient_quota"},
		{strings.Replace(request, ":8", ":0", 1), "invalid_max_tokens"},
		{`{"stream":true}`, "invalid_request"},
	} {
		b := f.create(tc.data, 3)
		f.enqueue(b)
		f.run()
		task, err := f.Queue.InspectTask(ctx, b.Task(0).ID)
		if err != nil || task.State != queue.Dead || task.Attempt != 1 {
			t.Fatal(task, err)
		}
		i, err := f.Store.Item(ctx, b.ID, 0)
		if err != nil || i.Status != batch.Failed || i.ErrorCode != tc.code {
			t.Fatal(i, err)
		}
	}
	if f.p.calls.Load() != 1 {
		t.Fatal(f.p.calls.Load())
	}
	_, err := f.Queue.Enqueue(ctx, queue.Task{ID: "junk", Payload: "bad", MaxRetries: 3}, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.run()
}

func TestLostLeaseCancelsProvider(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	started := make(chan struct{})
	f.p.call = func(ctx context.Context) (*adapter.ChatResponse, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	b := f.create(request, 1)
	f.enqueue(b)
	task, l := f.claim()
	done := make(chan error, 1)
	go func() { done <- f.execute(ctx, task, l) }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("provider not called")
	}
	f.now.Add(200)
	if ids, err := f.Queue.Reclaim(ctx, 1, 0); err != nil || len(ids) != 1 {
		t.Fatal(ids, err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("lost lease did not cancel provider")
	}
	f.repair(ctx, "")
	i, err := f.Store.Item(ctx, b.ID, 0)
	if err != nil || i.Status != batch.Failed || i.ErrorCode != "task_dead" {
		t.Fatal(i, err)
	}
	bal, err := f.Ledger.GetTenantBalance(ctx, "tenant")
	if err != nil || bal.ReservedMicros != 0 || bal.BalanceMicros != 10000 {
		t.Fatal(bal, err)
	}
}

type failUsage struct{ ledger.Store }

func (f failUsage) IngestUsageBatch(context.Context, []*ledger.UsageEvent) (int64, error) {
	return 0, errors.New("lost usage RPC")
}

func TestResumeAfterPersistBeforeAck(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	b := f.create(request, 3)
	f.enqueue(b)
	real := f.Ledger
	f.Ledger = failUsage{real}
	task, l := f.claim()
	if err := f.execute(ctx, task, l); err == nil {
		t.Fatal("expected usage outage")
	}
	i, err := f.Store.Item(ctx, b.ID, 0)
	if err != nil || !i.BillingPending || i.Status != batch.Completed {
		t.Fatal(i, err)
	}
	f.Ledger = real
	f.repair(ctx, "")
	f.now.Add(200)
	if ids, err := f.Queue.Reclaim(ctx, 1, 0); err != nil || len(ids) != 1 {
		t.Fatal(ids, err)
	}
	f.run()
	bal, err := real.GetTenantBalance(ctx, "tenant")
	if err != nil || bal.ReservedMicros != 0 || bal.TotalSettledMicros != 7 || bal.UsageEventCount != 1 || f.p.calls.Load() != 1 {
		t.Fatal(bal, err)
	}
}

func TestCanceledAndArguments(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	b := f.create(request, 2)
	f.enqueue(b)
	if _, _, err := f.Store.Cancel(ctx, b.ID); err != nil {
		t.Fatal(err)
	}
	f.run()
	if f.p.calls.Load() != 0 {
		t.Fatal("called on canceled item")
	}
	if err := new(Runner).Run(ctx); err == nil {
		t.Fatal("empty worker")
	}
	f.Config.Worker.Concurrency = 0
	if err := f.Run(ctx); err == nil {
		t.Fatal("invalid concurrency")
	}
	f.Ledger = nil
	if e := f.reserve(ctx, b, batch.Item{}, &adapter.ChatRequest{}); e == nil || e.StatusCode != 503 {
		t.Fatal(e)
	}
	if err := f.bill(ctx, b, batch.Item{BillingPending: true}); err == nil {
		t.Fatal("missing ledger")
	}
}
