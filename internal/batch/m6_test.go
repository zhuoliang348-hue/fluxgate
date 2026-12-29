package batch

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

func TestM6ConcurrentAdmission(t *testing.T) {
	ctx := t.Context()
	s := NewMemStore()
	in := Batch{TenantID: "t", Priority: "high", MaxRetries: 1, ActiveLimit: 3, IdempotencyKey: "same"}
	a, err := s.Create(ctx, in, sample(2))
	check(t, err)
	var wg sync.WaitGroup
	var admitted atomic.Int64
	for range 20 {
		wg.Go(func() {
			x := in
			x.IdempotencyKey = ""
			if _, err := s.Create(ctx, x, sample(1)); err == nil {
				admitted.Add(1)
			} else if !errors.Is(err, ErrBacklog) {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if n, err := s.CountActiveItems(ctx, "t"); err != nil || n != 3 || admitted.Load() != 1 {
		t.Fatal(n, err)
	}
	if old, err := s.Create(ctx, in, sample(2)); err != nil || old.ID != a.ID {
		t.Fatal(old, err)
	}
	_, _, err = s.Cancel(ctx, a.ID)
	check(t, err)
	if n, err := s.CountActiveItems(ctx, "t"); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	db := &sqlScript{t: t, rows: []testRow{{int64(1)}, {int64(3)}, nil, {int64(0)}}, writes: []string{"SELECT pg_advisory", "SELECT pg_advisory", "INSERT INTO batches"}}
	pg := NewPGStore(nil)
	pg.db = db
	if n, err := pg.CountActiveItems(ctx, "t"); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if _, err := pg.Create(ctx, in, sample(1)); err != ErrBacklog {
		t.Fatal(err)
	}
	in.ID = "id"
	if _, err := pg.Create(ctx, in, sample(1)); err != nil {
		t.Fatal(err)
	}
}
