package worker

import (
	"context"
	"errors"

	"github.com/fluxgate/fluxgate/internal/batch"
	"github.com/fluxgate/fluxgate/internal/queue"
	"github.com/redis/go-redis/v9"
)

// Advance a bounded keyset cursor. This also covers a gateway crash after
// SQL commit but before enqueue, and a worker crash after Nack before Finish.
func (r *Runner) repair(ctx context.Context, after string) string {
	const limit = 128
	refs, err := r.Store.Pending(ctx, after, limit)
	if err != nil {
		r.report(err)
		return after
	}
	for _, ref := range refs {
		if ctx.Err() != nil {
			break
		}
		r.report(r.reconcile(ctx, ref))
		after = ref.RequestID
	}
	if len(refs) < limit {
		return ""
	}
	return after
}

func (r *Runner) reconcile(ctx context.Context, ref batch.Ref) error {
	if ref.BillingPending {
		b, err := r.Store.Get(ctx, ref.BatchID)
		if err != nil {
			return err
		}
		i, err := r.Store.Item(ctx, ref.BatchID, ref.Index)
		if err != nil {
			return err
		}
		return r.bill(ctx, b, i)
	}
	t, err := r.Queue.InspectTask(ctx, ref.TaskID)
	if errors.Is(err, redis.Nil) && ref.RequestID == ref.TaskID {
		b, err := r.Store.Get(ctx, ref.BatchID)
		if err != nil {
			return err
		}
		_, err = r.Queue.Enqueue(ctx, b.Task(ref.Index), 0)
		return err
	}
	if err != nil || t.State != queue.Dead {
		return err
	}
	j := batch.Job{BatchID: ref.BatchID, Index: ref.Index}
	l := queue.Lease{TaskID: ref.TaskID, Token: t.Token}
	if t.StatusCode == 0 {
		t.StatusCode, t.ErrorCode = 503, "task_dead"
	}
	return r.commit(ctx, j, l, batch.Result{Status: batch.Failed, StatusCode: t.StatusCode, ErrorCode: t.ErrorCode, ErrorMessage: t.LastError, Upstream: t.Upstream})
}
