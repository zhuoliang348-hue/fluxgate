package ledger

import (
	"context"
	"errors"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"go.uber.org/goleak"
)

func TestMemStore(t *testing.T) {
	ctx := t.Context()
	db := NewMemStore()
	hash := strings.Repeat("0", 64)
	k := Key{TenantID: "t", KeyID: "k", BalanceMicros: 100}
	if db.SeedKey(ctx, "plain", k) != ErrInvalid {
		t.Fatal("stored plaintext")
	}
	if err := db.SeedKey(ctx, hash, k); err != nil {
		t.Fatal(err)
	}
	if err := db.SeedKey(ctx, strings.Repeat("1", 64), k); err != ErrConflict {
		t.Fatal(err)
	}
	if _, err := db.ValidateAPIKey(ctx, "unknown"); err != ErrNotFound {
		t.Fatal(err)
	}
	if _, err := db.GetTenantBalance(ctx, "other"); err != ErrNotFound {
		t.Fatal(err)
	}
	reserve := func(id string, n int64) (Result, error) { return db.Reserve(ctx, id, "t", "k", "m", n) }
	if _, err := reserve("", 10); err != ErrInvalid {
		t.Fatal(err)
	}
	if _, err := db.Reserve(ctx, "r", "other", "k", "m", 1); err != ErrNotFound {
		t.Fatal(err)
	}
	if _, err := reserve("a", 110); err != ErrInsufficientQuota {
		t.Fatal(err)
	}
	if r, err := reserve("a", 80); err != nil || !r.Reserved || r.RemainingBalanceMicros != 20 {
		t.Fatal(r, err)
	}
	if r, err := reserve("a", 80); err != nil || !r.AlreadyExists {
		t.Fatal(r, err)
	}
	if _, err := reserve("a", 90); err != ErrConflict {
		t.Fatal(err)
	}
	if k, err := db.ValidateAPIKey(ctx, hash); err != nil || k.BalanceMicros != 20 {
		t.Fatal(k, err)
	}
	if r, err := db.Settle(ctx, "a", 10, 2, 3); err != nil || r.RefundedMicros != 70 {
		t.Fatal(r, err)
	}
	if r, err := db.Refund(ctx, "a", ""); err != nil || r.Refunded || r.RefundedMicros != 0 {
		t.Fatal(r, err)
	}
	if r, err := db.Settle(ctx, "a", 11, 2, 4); err != nil || r.RefundedMicros != 70 {
		t.Fatal(r, err)
	}
	if _, err := db.Settle(ctx, "bad", -1, 0, 0); err != ErrInvalid {
		t.Fatal(err)
	}
	if _, err := db.Refund(ctx, "bad", ""); err != ErrNotFound {
		t.Fatal(err)
	}
	if _, err := reserve("b", 40); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if r, err := db.Refund(ctx, "b", "cancel"); err != nil || !r.Refunded || r.RefundedMicros != 40 {
			t.Fatal(r, err)
		}
	}
	if _, err := reserve("c", 20); err != nil {
		t.Fatal(err)
	}
	if r, err := db.Settle(ctx, "c", 200, 10, 10); err != nil || r.ExtraChargedMicros != 70 || db.records["c"].Actual != 200 {
		t.Fatal(r, err)
	}
	if err := db.SeedKey(ctx, hash, k); err != nil {
		t.Fatal(err)
	}
	event := &UsageEvent{RequestId: "c", TenantId: "t"}
	if n, err := db.IngestUsageBatch(ctx, []*UsageEvent{event, event}); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	event.CostMicros = 99
	if db.events["c"].CostMicros != 0 {
		t.Fatal("mutable event")
	}
	if _, err := db.IngestUsageBatch(ctx, []*UsageEvent{nil}); err != ErrInvalid {
		t.Fatal(err)
	}
	if _, err := db.IngestUsageBatch(ctx, []*UsageEvent{{RequestId: "d", TenantId: "x"}}); err != ErrNotFound {
		t.Fatal(err)
	}
	if b, err := db.GetTenantBalance(ctx, "t"); err != nil || b != (Balance{TotalSettledMicros: 100, UsageEventCount: 1}) {
		t.Fatal(b, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if db.SeedKey(canceled, hash, k) != context.Canceled {
		t.Fatal("canceled")
	}
	_, e1 := db.Reserve(canceled, "a", "t", "k", "m", 5)
	_, e2 := db.Refund(canceled, "b", "")
	_, e3 := db.IngestUsageBatch(canceled, nil)
	if e1 != context.Canceled || e2 != e1 || e3 != e1 {
		t.Fatal(e1, e2, e3)
	}
}

func TestPricing(t *testing.T) {
	p := Pricing{Default: Price{1, 2}, Models: map[string]Price{"m": {1000, 3000}}, DefaultMaxTokens: 7}
	if p.Validate() != nil || p.Cost("x", 2, 3) != 1 || p.Cost("m", 1, 3) != 10 {
		t.Fatal(p)
	}
	req := &adapter.ChatRequest{Model: "m", Messages: []adapter.ChatMessage{{Role: "user", Content: []byte(`"hi"`)}}}
	if n, c, err := p.Estimate(req); err != nil || n != 10 || c != 24 {
		t.Fatal(n, c, err)
	}
	req.MaxTokens = new(0)
	if _, _, err := p.Estimate(req); err != ErrInvalid {
		t.Fatal(err)
	}
	if p.Cost("m", math.MaxInt64, math.MaxInt64) != math.MaxInt64 || p.Cost("m", math.MaxInt64, 0) != math.MaxInt64 {
		t.Fatal("overflow")
	}
	p.Models["bad"] = Price{-1, 0}
	if p.Validate() != ErrInvalid || (Pricing{}).Validate() != ErrInvalid {
		t.Fatal("invalid price")
	}
}

type sinkFunc func(context.Context, []*UsageEvent) (int64, error)

func (s sinkFunc) IngestUsageBatch(ctx context.Context, v []*UsageEvent) (int64, error) {
	return s(ctx, v)
}

func TestFlusher(t *testing.T) {
	defer goleak.VerifyNone(t)
	cfg := DefaultFlushConfig()
	cfg.QueueSize, cfg.BatchSize, cfg.FlushInterval = 3, 8, 5*time.Millisecond
	var calls atomic.Int64
	var count int
	flushed := make(chan struct{}, 1)
	f := NewFlusher(sinkFunc(func(ctx context.Context, events []*UsageEvent) (int64, error) {
		if calls.Add(1) < 3 {
			return 0, errors.New("transient")
		}
		count += len(events)
		select {
		case flushed <- struct{}{}:
		default:
		}
		return int64(len(events)), nil
	}), cfg)
	if err := f.Enqueue(t.Context(), &UsageEvent{}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-flushed:
	case <-time.After(time.Second):
		t.Fatal("timer")
	}
	var wg sync.WaitGroup
	var accepted atomic.Int64
	for range 200 {
		wg.Go(func() {
			if f.Enqueue(t.Context(), &UsageEvent{}) == nil {
				accepted.Add(1)
			}
		})
	}
	if err := f.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if count != int(accepted.Load())+1 || f.Enqueue(t.Context(), nil) != ErrClosed || f.Shutdown(t.Context()) != nil {
		t.Fatal(count, accepted.Load())
	}
}

func TestFlusherFailedDrain(t *testing.T) {
	defer goleak.VerifyNone(t)
	hold := make(chan struct{})
	cfg := FlushConfig{QueueSize: 1, BatchSize: 1, FlushInterval: time.Hour}
	f := NewFlusher(sinkFunc(func(context.Context, []*UsageEvent) (int64, error) { <-hold; return 0, ErrInvalid }), cfg)
	for range 2 {
		if err := f.Enqueue(t.Context(), &UsageEvent{}); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if f.Enqueue(ctx, nil) != context.Canceled || f.Shutdown(ctx) != context.Canceled {
		t.Error("cancellation")
	}
	close(hold)
	if err := f.Shutdown(t.Context()); err != ErrInvalid {
		t.Fatal(err)
	}
}

func BenchmarkReserveSettle(b *testing.B) {
	s := NewMemStore()
	_ = s.SeedKey(b.Context(), strings.Repeat("f", 64), Key{TenantID: "t", KeyID: "k", BalanceMicros: math.MaxInt64})
	for i := 0; b.Loop(); i++ {
		id := strconv.Itoa(i)
		if _, err := s.Reserve(b.Context(), id, "t", "k", "m", 5); err != nil {
			b.Fatal(err)
		}
		if _, err := s.Settle(b.Context(), id, 3, 2, 1); err != nil {
			b.Fatal(err)
		}
		delete(s.records, id)
	}
}
