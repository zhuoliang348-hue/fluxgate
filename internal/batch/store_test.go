package batch

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/fluxgate/fluxgate/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
)

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func sample(n int) []Item {
	v := make([]Item, n)
	for i := range v {
		v[i] = Item{Model: "m", Request: []byte(`{"model":"m"}`)}
	}
	return v
}

func contract(t *testing.T, s Store) {
	ctx := t.Context()
	in := Batch{TenantID: rand.Text(), KeyID: "key", Priority: "default", MaxRetries: 3, IdempotencyKey: "idem", WebhookURL: "https://example.com"}
	b, err := s.Create(ctx, in, sample(3))
	check(t, err)
	if b.Status != Queued || b.WebhookStatus != "pending" || b.Total != 3 || b.ID == "" {
		t.Fatal(b)
	}
	duplicate, err := s.Create(ctx, in, sample(1))
	check(t, err)
	if duplicate.ID != b.ID || duplicate.Total != 3 {
		t.Fatal(duplicate)
	}
	in.TenantID = rand.Text()
	other, err := s.Create(ctx, in, sample(3))
	check(t, err)
	if other.ID == b.ID {
		t.Fatal("tenant collision")
	}
	b, i, err := s.Start(ctx, b.ID, 0, 1, 1)
	check(t, err)
	if b.Status != InProgress || i.Status != Running || i.RequestID != RequestID(b.ID, 0) || b.Task(0).ID != i.RequestID {
		t.Fatal(b, i)
	}
	_, _, err = s.Start(ctx, b.ID, 0, 2, 3)
	check(t, err)
	if _, _, err = s.Start(ctx, b.ID, 0, 1, 1); err != ErrStale {
		t.Fatal(err)
	}
	if _, _, err = s.Finish(ctx, b.ID, 0, 1, Result{Status: Completed}); err != ErrStale {
		t.Fatal(err)
	}
	result := Result{Status: Completed, Response: []byte(`{"choices":[]}`), CostMicros: 7}
	b, done, err := s.Finish(ctx, b.ID, 0, 3, result)
	check(t, err)
	if b.Completed != 1 || done || !b.CompletedAt.IsZero() {
		t.Fatal(b, done)
	}
	_, _, err = s.Start(ctx, b.ID, 1, 1, 4)
	check(t, err)
	_, _, err = s.Start(ctx, b.ID, 2, 1, 5)
	check(t, err)
	var wg sync.WaitGroup
	var winners atomic.Int32
	for n := range 24 {
		wg.Go(func() {
			_, won, err := s.Finish(ctx, b.ID, n%3, 6, Result{Status: Failed, ErrorCode: "bad"})
			if err != nil {
				t.Error(err)
			}
			if won {
				winners.Add(1)
			}
		})
	}
	wg.Wait()
	final, err := s.Get(ctx, b.ID)
	check(t, err)
	if winners.Load() != 1 || final.Status != Completed || final.Completed != 1 || final.Failed != 2 || final.CompletedAt.IsZero() {
		t.Fatal(final, winners.Load())
	}
	if _, won, err := s.Cancel(ctx, b.ID); err != nil || won {
		t.Fatal(won, err)
	}
	check(t, s.SetWebhook(ctx, b.ID, "delivered"))
	check(t, s.Billed(ctx, b.ID, 0, 5))
	check(t, s.Billed(ctx, b.ID, 0, 9))
	list, err := s.Results(ctx, b.ID)
	check(t, err)
	if len(list) != 3 || list[0].Attempts != 2 || list[0].Status != Completed || list[0].CostMicros != 5 || list[0].BillingPending || list[2].Index != 2 {
		t.Fatal(list)
	}
	list[0].Request[0] = 'x'
	list[0].Response[0] = 'x'
	i, err = s.Item(ctx, b.ID, 0)
	check(t, err)
	if !i.Request.IsValid() || !i.Response.IsValid() {
		t.Fatal("mutable result leaked")
	}
	_, _, err = s.Start(ctx, other.ID, 0, 1, 1)
	check(t, err)
	_, _, err = s.Finish(ctx, other.ID, 0, 1, result)
	check(t, err)
	_, _, err = s.Start(ctx, other.ID, 1, 1, 2)
	check(t, err)
	canceled, won, err := s.Cancel(ctx, other.ID)
	check(t, err)
	if !won || canceled.Status != Canceled || canceled.Canceled != 2 || canceled.Completed != 1 {
		t.Fatal(canceled)
	}
	_, late, err := s.Start(ctx, other.ID, 1, 2, 5)
	check(t, err)
	if late.Status != Canceled || !late.BillingPending {
		t.Fatal(late)
	}
	if _, won, err = s.Finish(ctx, other.ID, 1, 2, result); err != nil || won {
		t.Fatal(won, err)
	}
	in.IdempotencyKey = ""
	for range 2 {
		all, err := s.Create(ctx, in, sample(1))
		check(t, err)
		all, won, err = s.Finish(ctx, all.ID, 0, 5, Result{Status: Failed})
		check(t, err)
		if !won || all.Status != Failed {
			t.Fatal(all)
		}
	}
	refs, err := s.Pending(ctx, "", 2)
	check(t, err)
	if len(refs) != 2 || refs[0].RequestID >= refs[1].RequestID {
		t.Fatal(refs)
	}
	if _, err := s.Get(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if _, err := s.Results(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if _, err := s.Item(ctx, b.ID, 99); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if _, _, err := s.Start(ctx, b.ID, 99, 1, 1); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
}

func TestMemContract(t *testing.T) { contract(t, NewMemStore()) }

func TestPGContract(t *testing.T) {
	dsn := os.Getenv("FLUXGATE_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("set FLUXGATE_TEST_PG_DSN")
	}
	ctx := t.Context()
	pool, err := pgxpool.New(ctx, dsn)
	check(t, err)
	defer pool.Close()
	// Isolate the pending-work scan from concurrently running integration workers.
	schema := "m4_" + rand.Text()
	_, err = pool.Exec(ctx, "CREATE SCHEMA "+schema)
	check(t, err)
	defer pool.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
	cfg := pool.Config()
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	check(t, err)
	defer db.Close()
	check(t, migrations.Migrate(ctx, db))
	contract(t, NewPGStore(db))
}

func TestInvalidAndCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	s := NewMemStore()
	in := Batch{Priority: "high", MaxRetries: 1, ID: "original"}
	if _, err := s.Create(ctx, in, nil); err != ErrInvalid {
		t.Fatal(err)
	}
	if _, err := s.Create(ctx, in, []Item{{}}); err != ErrInvalid {
		t.Fatal(err)
	}
	if _, _, err := s.Start(ctx, "", -1, 0, 0); err != ErrInvalid {
		t.Fatal(err)
	}
	if _, _, err := s.Finish(ctx, "", 0, 0, Result{}); err != ErrInvalid {
		t.Fatal(err)
	}
	if err := s.Billed(ctx, "", -1, 0); err != ErrInvalid {
		t.Fatal(err)
	}
	for range 2 {
		_, err := s.Create(ctx, in, sample(1))
		check(t, err)
	}
	cancel()
	if _, err := s.Create(ctx, in, sample(1)); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, _, err := s.Cancel(ctx, in.ID); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func BenchmarkMemCreateStartFinish(b *testing.B) {
	ctx := b.Context()
	s := NewMemStore()
	in := Batch{Priority: "high", MaxRetries: 3}
	items := sample(1)
	for n := 0; b.Loop(); n++ {
		if n%1024 == 0 {
			s = NewMemStore()
		}
		job, err := s.Create(ctx, in, items)
		if err != nil {
			b.Fatal(err)
		}
		if _, _, err = s.Start(ctx, job.ID, 0, 1, 1); err != nil {
			b.Fatal(err)
		}
		if _, done, err := s.Finish(ctx, job.ID, 0, 1, Result{Status: Completed}); err != nil || !done {
			b.Fatal(done, err)
		}
	}
}
