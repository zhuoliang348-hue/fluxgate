package ledger

import (
	"context"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/jackc/pgx/v5"
)

func TestM6Expiry(t *testing.T) {
	ctx := t.Context()
	now := time.Unix(100, 0)
	db := NewMemStoreWithClock(func() time.Time { return now })
	k := Key{TenantID: "t", KeyID: "k", BalanceMicros: 100, AllowedModels: []string{"m"}, RPMLimit: 4, Revoked: true}
	if err := db.SeedKey(ctx, strings.Repeat("1", 64), k); err != nil {
		t.Fatal(err)
	}
	got, err := db.GetKeyPolicy(ctx, "k")
	if err != nil || !got.Revoked || got.RPMLimit != 4 || got.BalanceMicros != 0 {
		t.Fatal(got, err)
	}
	got.AllowedModels[0] = "changed"
	if got, _ := db.GetKeyPolicy(ctx, "k"); got.AllowedModels[0] != "m" {
		t.Fatal(got)
	}
	if _, err := db.GetKeyPolicy(ctx, "missing"); err != ErrNotFound {
		t.Fatal(err)
	}
	for id, ttl := range map[string]time.Duration{"a": time.Second, "b": 2 * time.Second, "c": 0, "paid": time.Second} {
		if _, err := db.ReserveWithTTL(ctx, id, "t", "k", "m", 20, ttl); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Settle(ctx, "paid", 7, 3, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExpireReservations(ctx, now, 0); err != ErrInvalid {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := db.ExpireReservations(canceled, now, 1); err != context.Canceled {
		t.Fatal(err)
	}
	if n, err := db.ExpireReservations(ctx, now.Add(2*time.Second), 1); n != 1 || err != nil || db.records["a"].Reason != "reservation_expired" {
		t.Fatal(n, err)
	}
	var wg sync.WaitGroup
	var total atomic.Int64
	for range 10 {
		wg.Go(func() {
			n, err := db.ExpireReservations(ctx, now.Add(5*time.Minute-time.Nanosecond), 4)
			if err != nil {
				t.Error(err)
			}
			total.Add(n)
		})
	}
	wg.Wait()
	if total.Load() != 1 {
		t.Fatal(total.Load())
	}
	if n, err := db.ExpireReservations(ctx, now.Add(5*time.Minute), 1); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	b, err := db.GetTenantBalance(ctx, "t")
	if err != nil || b != (Balance{BalanceMicros: 93, TotalSettledMicros: 7}) {
		t.Fatal(b, err)
	}
	for bytes, want := range map[int64]int64{-1: 0, 0: 0, 1: 1, 4: 1, 5: 2, math.MaxInt64: 1 << 61} {
		if EstimateCompletionTokens(bytes) != want {
			t.Fatal(bytes)
		}
	}
	if EstimatePromptTokens(&adapter.ChatRequest{Messages: []adapter.ChatMessage{{Role: "user"}}}) != 2 {
		t.Fatal("prompt")
	}
}

type expiringDB struct{ *scriptDB }
type candidates struct {
	pgx.Rows
	n      int
	closed bool
}

func (r *candidates) Next() bool { r.n++; return r.n <= 3 }
func (r *candidates) Scan(dst ...any) error {
	*dst[0].(*string) = []string{"", "paid", "refunded", "pending"}[r.n]
	return nil
}
func (r *candidates) Close()     { r.closed = true }
func (r *candidates) Err() error { return nil }
func (s expiringDB) Query(_ context.Context, q string, _ ...any) (pgx.Rows, error) {
	if strings.Contains(q, "FOR UPDATE") || s.tx {
		s.t.Fatal("locking candidate scan")
	}
	return &candidates{}, nil
}
func TestM6PGExpiryRace(t *testing.T) {
	ctx := t.Context()
	receipt := func(state string) scanRow {
		return scanRow{"t", "k", "m", int64(30), state, int64(70), int64(0), int64(0)}
	}
	db := &scriptDB{t: t, reads: []scanRow{{"t", "k", true, int64(4), int64(8), []string{"m"}}, receipt(settled), receipt(refunded), receipt(reserved), {int64(70), int64(30), int64(0)}}, writes: []string{"UPDATE ledger_reservations", "UPDATE tenants"}}
	s := &PGStore{expiringDB{db}}
	if k, err := s.GetKeyPolicy(ctx, "k"); err != nil || k.TPMLimit != 8 || !k.Revoked {
		t.Fatal(k, err)
	}
	if n, err := s.ExpireReservations(ctx, time.Now(), 3); n != 1 || err != nil || db.commits != 3 || len(db.writes) != 0 {
		t.Fatal(n, err, db)
	}
}
