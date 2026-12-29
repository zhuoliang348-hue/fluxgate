package queue

import (
	"testing"
	"time"
)

func TestM6DeferFencing(t *testing.T) {
	ctx := t.Context()
	now := time.UnixMilli(10000)
	q, _ := testQueue(t, func() time.Time { return now })
	if _, err := q.Enqueue(ctx, Task{ID: "job", MaxRetries: 1}, 0); err != nil {
		t.Fatal(err)
	}
	var prev Lease
	for range 4 {
		job, l, err := q.Claim(ctx, "w", time.Second)
		if err != nil || job == nil || job.Attempt != 1 || l.Token <= prev.Token {
			t.Fatal(job, l, err)
		}
		if state, err := q.Defer(ctx, prev, "stale", time.Second); err != nil || state != Fenced {
			t.Fatal(state, err)
		}
		if state, err := q.Defer(ctx, l, "rate_limited:rpm", time.Second); err != nil || state != Deferred {
			t.Fatal(state, err)
		}
		item, err := q.InspectTask(ctx, "job")
		if err != nil || item.State != "delayed" || item.Attempt != 0 || item.LeaseUntilMS != 0 || item.LastError != "rate_limited:rpm" || item.UpdatedAtMS != now.UnixMilli() {
			t.Fatal(item, err)
		}
		if s, err := q.Stats(ctx); err != nil || s != (Stats{Delayed: 1}) {
			t.Fatal(s, err)
		}
		now = now.Add(time.Second)
		if n, err := q.Promote(ctx, 1); err != nil || n != 1 {
			t.Fatal(n, err)
		}
		prev = l
	}
}
