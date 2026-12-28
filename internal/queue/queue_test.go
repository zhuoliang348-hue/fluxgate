package queue

import (
	"context"
	"crypto/rand"
	"errors"
	"math"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func testQueue(t testing.TB, clock func() time.Time) (*Queue, *miniredis.Miniredis) {
	t.Helper()
	srv, err := miniredis.Run()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	db := redis.NewClient(&redis.Options{Addr: srv.Addr(), MaxRetries: -1})
	t.Cleanup(func() { db.Close() })
	return New(db, Options{Prefix: "test:", Clock: clock}), srv
}

func TestLifecycle(t *testing.T) {
	ctx := t.Context()
	now := time.UnixMilli(10000)
	q, srv := testQueue(t, func() time.Time { return now })
	task := Task{ID: "one", Payload: "data", Priority: "low", MaxRetries: 2}
	for _, want := range []bool{false, true} {
		if exists, err := q.Enqueue(ctx, task, time.Second); err != nil || exists != want {
			t.Fatal(exists, err)
		}
		task.Payload = "changed"
	}
	if s, err := q.Stats(ctx); err != nil || s != (Stats{Delayed: 1}) {
		t.Fatal(s, err)
	}
	if n, err := q.Promote(ctx, 1); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	now = now.Add(time.Second)
	if n, err := q.Promote(ctx, 1); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if _, err := q.Enqueue(ctx, Task{ID: "two", MaxRetries: 1}, 0); err != nil {
		t.Fatal(err)
	}
	if s, err := q.Stats(ctx); err != nil || s != (Stats{Default: 1, Low: 1}) {
		t.Fatal(s, err)
	}
	task1, l, err := q.Claim(ctx, "worker", time.Second, "low", "default")
	if err != nil || task1.Payload != "data" || task1.Priority != "low" || l.Attempt != 1 || l.Token != 1 || l.LeaseUntil.UnixMilli() != 12000 {
		t.Fatal(task1, l, err)
	}
	now = now.Add(500 * time.Millisecond)
	if ok, err := q.Renew(ctx, l, time.Second); err != nil || !ok {
		t.Fatal(ok, err)
	}
	now = now.Add(500 * time.Millisecond)
	if ids, err := q.Reclaim(ctx, 1, 0); err != nil || len(ids) != 0 {
		t.Fatal(ids, err)
	}
	bad := l
	bad.WorkerID = "bad"
	if ok, err := q.Ack(ctx, bad); err != nil || ok {
		t.Fatal(ok, err)
	}
	if result, err := q.Nack(ctx, l, "error", true, time.Second); err != nil || result != Retry {
		t.Fatal(result, err)
	}
	_, second, err := q.Claim(ctx, "worker", time.Second)
	if err != nil || second.TaskID != "two" {
		t.Fatal(second, err)
	}
	now = now.Add(time.Second)
	if ok, err := q.Renew(ctx, second, time.Second); err != nil || ok {
		t.Fatal(ok, err)
	}
	if ids, err := q.Reclaim(ctx, 1, 0); err != nil || len(ids) != 1 || ids[0] != "two" {
		t.Fatal(ids, err)
	}
	if n, err := q.Promote(ctx, 1); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	_, retry, err := q.Claim(ctx, "worker", time.Second)
	if err != nil || retry.Attempt != 2 || retry.Token <= l.Token {
		t.Fatal(retry, err)
	}
	if result, err := q.Nack(ctx, retry, "last", true, 0); err != nil || result != Dead {
		t.Fatal(result, err)
	}
	if result, err := q.Nack(ctx, retry, "late", false, 0); err != nil || result != Fenced {
		t.Fatal(result, err)
	}
	if ids, err := q.DLQList(ctx, 5); err != nil || len(ids) != 2 || ids[0] != "two" || ids[1] != "one" {
		t.Fatal(ids, err)
	}
	if meta, err := q.InspectTask(ctx, "one"); err != nil || meta.LastError != "last" || meta.DeadAtMS != 13000 || meta.State != Dead {
		t.Fatal(meta, err)
	}
	for _, want := range []bool{true, false} {
		if ok, err := q.ReplayDLQ(ctx, "one"); err != nil || ok != want {
			t.Fatal(ok, err)
		}
	}
	rt, rl, err := q.Claim(ctx, "worker", time.Second)
	if err != nil || rt.Generation != 1 || rl.Attempt != 1 {
		t.Fatal(rt, err)
	}
	if ok, err := q.Ack(ctx, rl); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if s, err := q.Stats(ctx); err != nil || s != (Stats{DLQ: 1}) {
		t.Fatal(s, err)
	}
	srv.FastForward(25 * time.Hour)
	if _, err := q.InspectTask(ctx, "one"); err != redis.Nil {
		t.Fatal(err)
	}
	if task, _, err := q.Claim(ctx, "worker", time.Second); err != nil || task != nil {
		t.Fatal(task, err)
	}
}

func TestConcurrentFIFO(t *testing.T) {
	ctx := t.Context()
	q, _ := testQueue(t, nil)
	q = New(q.db, Options{})
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			if _, err := q.Enqueue(ctx, Task{ID: "first", MaxRetries: 3}, 0); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if _, err := q.Enqueue(ctx, Task{ID: "second", MaxRetries: 3}, 0); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"first", "second"} {
		task, l, err := q.Claim(ctx, "id", time.Minute)
		if err != nil || task.ID != id || task.CreatedAtMS == 0 {
			t.Fatal(task, err)
		}
		if ok, err := q.Ack(ctx, l); err != nil || !ok {
			t.Fatal(ok, err)
		}
	}
	if stats, err := q.Stats(ctx); err != nil || stats != (Stats{}) {
		t.Fatal(stats, err)
	}
}

func TestArgumentsAndBackoff(t *testing.T) {
	q, _ := testQueue(t, nil)
	ctx := t.Context()
	_, e1 := q.Enqueue(ctx, Task{}, 0)
	_, e2 := q.Promote(ctx, 0)
	_, _, e3 := q.Claim(ctx, "", 0)
	_, _, e4 := q.Claim(ctx, "w", time.Second, "invalid")
	_, e5 := q.Renew(ctx, Lease{}, 0)
	_, e6 := q.Reclaim(ctx, 0, 0)
	_, e7 := q.DLQList(ctx, 0)
	for _, e := range []error{e1, e2, e3, e4, e5, e6, e7} {
		if !errors.Is(e, ErrInvalid) {
			t.Fatal(e)
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := q.InspectTask(canceled, "id"); err == nil {
		t.Fatal("missing context error")
	}
	for i, want := range []time.Duration{10, 20, 40, 80, 90, 90} {
		for range 20 {
			if d := Backoff(i+1, 10, 90); d < want/2 || d > want {
				t.Fatal(i, d)
			}
		}
	}
	if Backoff(1, 0, time.Second) != 0 || Backoff(math.MaxInt, 1, math.MaxInt64) <= 0 {
		t.Fatal("overflow")
	}
}

func BenchmarkEnqueueClaimAck(b *testing.B) {
	q, _ := testQueue(b, nil)
	benchQueue(b, q)
}

func BenchmarkRedisEnqueueClaimAck(b *testing.B) {
	addr := os.Getenv("FLUXGATE_TEST_REDIS_ADDR")
	if addr == "" {
		b.Skip("set FLUXGATE_TEST_REDIS_ADDR")
	}
	db := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1})
	defer db.Close()
	prefix := "bench:" + rand.Text() + ":"
	defer db.Del(context.Background(), prefix+"seq")
	benchQueue(b, New(db, Options{Prefix: prefix, Retention: time.Second}))
}

func benchQueue(b *testing.B, q *Queue) {
	ctx := b.Context()
	for i := 0; b.Loop(); i++ {
		if _, err := q.Enqueue(ctx, Task{ID: strconv.Itoa(i), MaxRetries: 3}, 0); err != nil {
			b.Fatal(err)
		}
		_, l, err := q.Claim(ctx, "bench", time.Minute)
		if err != nil {
			b.Fatal(err)
		}
		if ok, err := q.Ack(ctx, l); err != nil || !ok {
			b.Fatal(err)
		}
	}
}
