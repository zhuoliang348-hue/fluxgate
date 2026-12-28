package ratelimit

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestBuckets(t *testing.T) {
	db := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr(), MaxRetries: -1})
	defer db.Close()
	for _, remote := range []bool{false, true} {
		var engine redis.Scripter
		if remote {
			engine = db
		}
		now := time.Unix(1000, 0)
		l := New(engine, LocalFallback, time.Second, func() time.Time { return now })
		use := func(n int64) Decision { return l.Consume(t.Context(), "a", 2, 10, n) }
		d := use(9)
		if !d.Allowed || d.RemainingTokens != 1 || d.Local == remote {
			t.Fatal(d)
		}
		if r := use(4); r.Reason != "tpm" || r.RemainingRequests != 1 || r.RetryAfterMS != 18000 {
			t.Fatal(r)
		}
		if err := l.Reconcile(t.Context(), d, 3); err != nil {
			t.Fatal(err)
		}
		d = use(7)
		if !d.Allowed || d.RemainingRequests != 0 || d.RemainingTokens != 0 {
			t.Fatal(d)
		}
		if err := l.Reconcile(t.Context(), d, 99); err != nil {
			t.Fatal(err)
		}
		now = now.Add(29999 * time.Millisecond)
		if r := use(2); r.Reason != "rpm" || r.RetryAfterMS != 1 || r.RemainingTokens != 4 {
			t.Fatal(r)
		}
		now = now.Add(time.Millisecond)
		if r := use(5); !r.Allowed {
			t.Fatal(r)
		}
		now = now.Add(3 * time.Minute)
		d = use(1)
		if !d.Allowed || d.RemainingTokens != 9 {
			t.Fatal(d)
		}
		if err := l.Reconcile(t.Context(), d, 0); err != nil {
			t.Fatal(err)
		}
		if !use(10).Allowed {
			t.Fatal("capacity not restored")
		}
	}
}

func TestDegradeAndConcurrency(t *testing.T) {
	ctx := t.Context()
	for _, mode := range []string{FailClosed, FailOpen} {
		l := New(nil, mode, time.Second, nil)
		if l.Consume(ctx, "a", 1, 1, 1).Allowed != (mode == FailOpen) {
			t.Fatal(mode)
		}
		if !l.Consume(ctx, "a", 0, 0, 1).Allowed {
			t.Fatal("disabled")
		}
	}
	l := New(nil, LocalFallback, time.Second, nil)
	var wg sync.WaitGroup
	var n atomic.Int64
	for range 100 {
		wg.Go(func() {
			if l.Consume(ctx, "key", 10, 0, 100).Allowed {
				n.Add(1)
			}
		})
	}
	wg.Wait()
	if n.Load() != 10 {
		t.Fatal(n.Load())
	}
	db := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	defer db.Close()
	l = New(db, FailClosed, time.Second, nil)
	d := l.Consume(ctx, "key", 0, 10, 5)
	if !d.Allowed || l.Reconcile(ctx, d, 5) != nil || l.Reconcile(ctx, d, 3) != nil {
		t.Fatal(d)
	}
}

func BenchmarkConsumeLocal(b *testing.B) {
	l := New(nil, LocalFallback, time.Second, nil)
	for b.Loop() {
		l.Consume(b.Context(), "k", 1e10, 1e10, 1)
	}
}

func BenchmarkConsumeLua(b *testing.B) {
	db := redis.NewClient(&redis.Options{Addr: miniredis.RunT(b).Addr()})
	defer db.Close()
	l := New(db, FailClosed, time.Second, nil)
	for b.Loop() {
		if d := l.Consume(b.Context(), "k", 1e10, 1e10, 1); !d.Allowed {
			b.Fatal(d)
		}
	}
}
