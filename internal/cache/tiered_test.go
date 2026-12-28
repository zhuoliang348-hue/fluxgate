package cache

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/redis/go-redis/v9"
)

func TestTieredStore(t *testing.T) {
	ctx := t.Context()
	r := miniredis.RunT(t)
	db := redis.NewClient(&redis.Options{Addr: r.Addr(), MaxRetries: -1})
	defer db.Close()
	l2 := NewRedisStore(db)
	now := time.Now()
	local := func() *LRU { return NewLRU(5, 100, func() time.Time { return now }) }
	l1 := local()
	a, b := NewTieredStore(local(), l2), NewTieredStoreWithTimeout(l1, l2, time.Minute, time.Second)
	if err := a.Set(ctx, "x", []byte("body"), time.Minute); err != nil {
		t.Fatal(err)
	}
	if data, ok, err := l2.Get(ctx, "x"); err != nil || !ok || string(data) != "body" {
		t.Fatal(ok, err)
	}
	r.FastForward(59 * time.Second)
	if data, ok, err := b.Get(ctx, "x"); err != nil || !ok || string(data) != "body" || l1.Stats().Entries != 1 {
		t.Fatal(ok, err)
	}
	now = now.Add(2 * time.Second)
	if _, ok, _ := l1.Get(ctx, "x"); ok {
		t.Fatal("L2 expiry extended")
	}
	if err := b.Delete(ctx, "x"); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := l2.Get(ctx, "x"); ok || err != nil {
		t.Fatal(ok, err)
	}
	if err := l2.Set(ctx, "x", nil, 0); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := b.Get(ctx, "x"); ok || err != nil {
		t.Fatal(ok, err)
	}
	_ = db.Close()
	if _, ok, err := b.Get(ctx, "x"); ok || err != nil {
		t.Fatal(ok, err)
	}
	if err := b.Set(ctx, "x", []byte("local"), time.Minute); err != nil {
		t.Fatal(err)
	}
	if v, _, err := b.Get(ctx, "x"); string(v) != "local" || err != nil {
		t.Fatal(err)
	}
	if err := b.Delete(ctx, "x"); err != nil {
		t.Fatal(err)
	}
	req := &adapter.ChatRequest{Model: "m"}
	if KeyWithTenant("", req) != Key(req) || KeyWithTenant("a", req) == KeyWithTenant("b", req) {
		t.Fatal("tenant namespace")
	}
	c := New(NewTieredStore(local(), local()), time.Minute)
	if _, err := c.DoTracked(ctx, "x", func(context.Context) (Result, error) { return Result{Data: []byte("body")}, nil }); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkTieredL1(b *testing.B) {
	c := NewTieredStore(NewLRU(5, 100, nil), NewLRU(5, 100, nil))
	_ = c.Set(b.Context(), "key", []byte("example"), time.Minute)
	for b.Loop() {
		c.Get(b.Context(), "key")
	}
}
