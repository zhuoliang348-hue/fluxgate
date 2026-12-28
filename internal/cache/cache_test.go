package cache

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"go.uber.org/goleak"
)

func TestLRU(t *testing.T) {
	now := time.Now()
	c := NewLRU(2, 5, func() time.Time { return now })
	ctx := t.Context()
	put := func(k, v string) {
		t.Helper()
		buf := []byte(v)
		if err := c.Set(ctx, k, buf, time.Second); err != nil {
			t.Fatal(err)
		}
		buf[0] = '!'
	}
	get := func(k, want string) {
		t.Helper()
		val, hit, err := c.Get(ctx, k)
		if err != nil || hit != (want != "") || string(val) != want {
			t.Fatal(k, hit, string(val), err)
		}
		if hit {
			val[0] = '?'
		}
	}
	put("a", "12")
	put("b", "34")
	get("a", "12")
	put("c", "5") // count bound
	get("b", "")
	get("a", "12")
	put("d", "12345") // byte bound removes both remaining entries
	put("e", "123456")
	if s := c.Stats(); s != (Stats{Hits: 2, Misses: 1, Evictions: 3, Entries: 1, Bytes: 5}) {
		t.Fatal(s)
	}
	get("d", "12345")
	put("d", "4")
	get("d", "4")
	now = now.Add(time.Second)
	get("d", "")
	put("x", "x")
	for range 2 {
		if err := c.Delete(ctx, "x"); err != nil {
			t.Fatal(err)
		}
	}
	if s := c.Stats(); s.Entries != 0 || s.Bytes != 0 || s.Misses != 2 {
		t.Fatal(s)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err := c.Get(canceled, "missing")
	if err != context.Canceled || c.Set(canceled, "a", nil, time.Hour) != err || c.Delete(canceled, "a") != err {
		t.Fatal(err)
	}
}

func TestConcurrentLRU(t *testing.T) {
	l := NewLRU(10, 100, nil)
	var wg sync.WaitGroup
	for i := range 100 {
		wg.Go(func() {
			key := string(rune('a' + i%16))
			_ = l.Set(t.Context(), key, []byte("hello"), time.Minute)
			_, _, _ = l.Get(t.Context(), key)
			if i%2 == 0 {
				_ = l.Delete(t.Context(), key)
			}
			if s := l.Stats(); s.Entries > 10 || s.Bytes != int64(s.Entries*5) {
				t.Error(s)
			}
		})
	}
	wg.Wait()
}

func TestKeyAndEligibility(t *testing.T) {
	base := `{"messages":[{"role":"user","content":[{"b":2,"a":1}],"tags":{"d":1,"c":0}}],"model":"m","temperature":0,"tools":[{"y":0,"x":1}],"seed":9007199254740992}`
	other := `{"seed":9007199254740992, "tools":[{"x":1,"y":0}],"temperature":0.0, "model":"m","messages":[{"tags":{"c":0,"d":1},"content":[{"a":1,"b":2}],"role":"user"}]}`
	var a, b adapter.ChatRequest
	if json.Unmarshal([]byte(base), &a) != nil || json.Unmarshal([]byte(other), &b) != nil {
		t.Fatal("decode")
	}
	b.Headers = make(http.Header)
	b.Headers.Set("X-Request-ID", "changed")
	k := Key(&a)
	if len(k) != 64 || k != Key(&b) || !Eligible(&b, true) {
		t.Fatal(k, Key(&b))
	}
	b.Extra = []byte(`{"seed":9007199254740993,"tools":[{"x":1,"y":0}]}`)
	if k == Key(&b) {
		t.Fatal("lost integer precision")
	}
	for _, change := range []func(*adapter.ChatRequest){
		func(r *adapter.ChatRequest) { r.MaxTokens = new(1) },
		func(r *adapter.ChatRequest) { r.Temperature = nil },
		func(r *adapter.ChatRequest) { r.Model = "x" },
		func(r *adapter.ChatRequest) { r.Messages = nil },
	} {
		copy := a
		change(&copy)
		if Key(&copy) == k {
			t.Fatal("key collision")
		}
	}
	b.Extra = []byte("{")
	if Key(&b) != "" {
		t.Fatal("invalid extension")
	}
	b.Temperature = new(0.1)
	if Eligible(&b, true) || !Eligible(&b, false) {
		t.Fatal("temperature")
	}
	b.Headers.Set("X-FluxGate-Cache", "EnAbLe")
	if !Eligible(&b, true) {
		t.Fatal("explicit enable")
	}
	b.Headers.Add("X-FluxGate-Cache", "bypass")
	if Eligible(&b, false) {
		t.Fatal("bypass must win")
	}
	b.Headers.Set("X-FluxGate-Cache", "enable")
	b.Headers.Add("Cache-Control", "private, NO-CACHE")
	if Eligible(&b, true) {
		t.Fatal("no-cache must win")
	}
	b.Headers.Del("Cache-Control")
	b.Stream = true
	if Eligible(&b, false) {
		t.Fatal("stream cached")
	}
}

func TestSharedErrorNeverStored(t *testing.T) {
	defer goleak.VerifyNone(t)
	synctest.Test(t, func(t *testing.T) {
		c := New(NewLRU(1, 1024, nil), time.Minute)
		var calls atomic.Int32
		release := make(chan struct{})
		sentinel := errors.New("failed")
		loader := func(ctx context.Context) (Result, error) {
			calls.Add(1)
			<-release
			return Result{Attempts: 1}, sentinel
		}
		var wg sync.WaitGroup
		for range 10 {
			wg.Go(func() {
				if _, err := c.Do(t.Context(), "k", loader); err != sentinel {
					t.Error(err)
				}
			})
		}
		synctest.Wait()
		if c.Waiters("k") != 10 {
			t.Fatal(c.Waiters("k"))
		}
		close(release)
		wg.Wait()
		success := func(context.Context) (Result, error) {
			calls.Add(1)
			return Result{Data: []byte("ok"), Attempts: 1}, nil
		}
		first, err := c.Do(t.Context(), "k", success)
		if err != nil || first.Hit {
			t.Fatal(first, err)
		}
		hit, err := c.Do(t.Context(), "k", loader)
		if err != nil || !hit.Hit || string(hit.Data) != "ok" || calls.Load() != 2 || c.Waiters("k") != 0 {
			t.Fatal(hit, err, calls.Load())
		}
	})
}

func TestFlightLastWaiterAndReplacement(t *testing.T) {
	defer goleak.VerifyNone(t)
	synctest.Test(t, func(t *testing.T) {
		c := New(NewLRU(1, 1024, nil), time.Minute)
		start := make(chan context.Context, 1)
		release := make(chan struct{})
		old := func(ctx context.Context) (Result, error) {
			start <- ctx
			<-release // Simulate a provider slow to acknowledge cancellation.
			return Result{Data: []byte("stale")}, nil
		}
		errCh := make(chan error, 2)
		join := func() context.CancelFunc {
			ctx, cancel := context.WithCancel(t.Context())
			go func() { _, err := c.Do(ctx, "k", old); errCh <- err }()
			synctest.Wait()
			return cancel
		}
		cancelFirst := join()
		ctx := <-start
		cancelSecond := join()
		cancelFirst()
		if <-errCh != context.Canceled || c.Waiters("k") != 1 || ctx.Err() != nil {
			t.Fatal("first cancellation reached provider")
		}
		cancelSecond()
		if <-errCh != context.Canceled || ctx.Err() != context.Canceled || c.Waiters("k") != 0 {
			t.Fatal("final cancellation did not reach provider")
		}
		fresh := make(chan struct{})
		go func() {
			_, err := c.Do(t.Context(), "k", func(ctx context.Context) (Result, error) {
				<-fresh
				return Result{Data: []byte("fresh")}, nil
			})
			errCh <- err
		}()
		synctest.Wait()
		close(release)
		synctest.Wait()
		if c.Waiters("k") != 1 || c.store.(*LRU).Stats().Entries != 0 {
			t.Fatal("stale flight deleted or polluted replacement")
		}
		close(fresh)
		if err := <-errCh; err != nil {
			t.Fatal(err)
		}
	})
}

func TestFlightCanceledAndPanic(t *testing.T) {
	var g Group
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := g.Do(canceled, "k", nil); err != context.Canceled {
		t.Fatal(err)
	}
	defer func() {
		if recover() != "boom" || g.Waiters("k") != 0 {
			t.Fatal("expected panic after cleanup")
		}
	}()
	_, _ = g.Do(t.Context(), "k", func(context.Context) (Result, error) { panic("boom") })
}

func BenchmarkLRUHit(b *testing.B) {
	c := NewLRU(1024, 32<<20, nil)
	_ = c.Set(b.Context(), "k", make([]byte, 1024), time.Hour)
	b.ReportAllocs()
	for b.Loop() {
		_, _, _ = c.Get(b.Context(), "k")
	}
}

func BenchmarkKey(b *testing.B) {
	var req adapter.ChatRequest
	_ = json.Unmarshal([]byte(`{"model":"m","messages":[{"role":"user","content":"hello"}],"temperature":0,"tools":[{"b":1,"a":2}]}`), &req)
	b.ReportAllocs()
	for b.Loop() {
		_ = Key(&req)
	}
}

func BenchmarkFlight(b *testing.B) {
	var g Group
	load := func(context.Context) (Result, error) { return Result{}, nil }
	b.ReportAllocs()
	for b.Loop() {
		_, _ = g.Do(b.Context(), "k", load)
	}
}
