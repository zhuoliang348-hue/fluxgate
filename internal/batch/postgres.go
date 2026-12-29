package batch

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

type database interface {
	Begin(context.Context) (pgx.Tx, error)
	QueryRow(context.Context, string, ...any) pgx.Row
	Query(context.Context, string, ...any) (pgx.Rows, error)
}
type PGStore struct {
	stateMachine
	db database
}

func NewPGStore(db *pgxpool.Pool) *PGStore {
	s := &PGStore{db: db}
	s.backend = s
	return s
}

const batchSelect = `SELECT batch_id,idempotency_key,tenant_id,key_id,status,priority,max_retries,total_items,
 completed_items,failed_items,canceled_items,webhook_url,webhook_status,created_at,completed_at FROM batches WHERE batch_id=$1`

func readBatch(row pgx.Row) (Batch, error) {
	var b Batch
	var end pgtype.Timestamptz
	err := row.Scan(&b.ID, &b.IdempotencyKey, &b.TenantID, &b.KeyID, &b.Status, &b.Priority, &b.MaxRetries, &b.Total,
		&b.Completed, &b.Failed, &b.Canceled, &b.WebhookURL, &b.WebhookStatus, &b.CreatedAt, &end)
	if errors.Is(err, pgx.ErrNoRows) {
		return Batch{}, ErrNotFound
	}
	b.CompletedAt = end.Time
	return b, err
}

const itemSelect = `SELECT batch_id,item_index,request_id,task_id,model,request_json,status,response_json,error_code,
 error_message,attempts,cost_micros,updated_at,lease_token,billing_pending,upstream,status_code FROM batch_items WHERE batch_id=$1`

func readItem(row pgx.Row) (Item, error) {
	var i Item
	var req, resp []byte
	err := row.Scan(&i.BatchID, &i.Index, &i.RequestID, &i.TaskID, &i.Model, &req, &i.Status, &resp, &i.ErrorCode, &i.ErrorMessage,
		&i.Attempts, &i.CostMicros, &i.UpdatedAt, &i.Token, &i.BillingPending, &i.Upstream, &i.StatusCode)
	if errors.Is(err, pgx.ErrNoRows) {
		return Item{}, ErrNotFound
	}
	i.Request, i.Response = req, resp
	return i, err
}

const activeSQL = `SELECT COALESCE(SUM(total_items - completed_items - failed_items - canceled_items), 0)
 FROM batches WHERE tenant_id = $1 AND status IN ('queued','in_progress')`

func (s *PGStore) CountActiveItems(ctx context.Context, tenantID string) (int64, error) {
	var n int64
	err := s.db.QueryRow(ctx, activeSQL, tenantID).Scan(&n)
	return n, err
}

func (s *PGStore) insert(ctx context.Context, b Batch, items []Item) (Batch, error) {
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		// Serialize admission across gateways, including tenants without an
		// account row. Recheck capacity inside the same transaction as INSERT.
		if b.ActiveLimit > 0 {
			if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 6))`, b.TenantID); err != nil {
				return err
			}
			var active int64
			if err := tx.QueryRow(ctx, activeSQL, b.TenantID).Scan(&active); err != nil {
				return err
			}
			if active+int64(b.Total) > int64(b.ActiveLimit) {
				if b.IdempotencyKey != "" {
					old, err := readBatch(tx.QueryRow(ctx, batchSelect+` OR (tenant_id=$2 AND idempotency_key=$3)`, b.ID, b.TenantID, b.IdempotencyKey))
					if err == nil {
						b = old
						return nil
					}
					if !errors.Is(err, ErrNotFound) {
						return err
					}
				}
				return ErrBacklog
			}
			b.ActiveLimit = 0
		}
		tag, err := tx.Exec(ctx, `INSERT INTO batches(batch_id,idempotency_key,tenant_id,key_id,status,priority,max_retries,
 total_items,webhook_url,webhook_status,created_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) ON CONFLICT DO NOTHING`,
			b.ID, b.IdempotencyKey, b.TenantID, b.KeyID, b.Status, b.Priority, b.MaxRetries, b.Total, b.WebhookURL, b.WebhookStatus, b.CreatedAt)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			b, err = readBatch(tx.QueryRow(ctx, batchSelect+` OR (tenant_id=$2 AND idempotency_key=$3 AND $3<>'')`, b.ID, b.TenantID, b.IdempotencyKey))
			return err
		}
		_, err = tx.CopyFrom(ctx, pgx.Identifier{"batch_items"},
			[]string{"batch_id", "item_index", "request_id", "task_id", "model", "request_json", "status", "updated_at"},
			pgx.CopyFromSlice(len(items), func(n int) ([]any, error) {
				i := items[n]
				return []any{i.BatchID, i.Index, i.RequestID, i.TaskID, i.Model, []byte(i.Request), i.Status, i.UpdatedAt}, nil
			}))
		return err
	})
	return b, err
}

func (s *PGStore) Get(ctx context.Context, id string) (Batch, error) {
	return readBatch(s.db.QueryRow(ctx, batchSelect, id))
}

func (s *PGStore) Item(ctx context.Context, id string, index int) (Item, error) {
	return readItem(s.db.QueryRow(ctx, itemSelect+" AND item_index=$2", id, index))
}

func (s *PGStore) Results(ctx context.Context, id string) ([]Item, error) {
	rows, err := s.db.Query(ctx, itemSelect+" ORDER BY item_index", id)
	if err != nil {
		return nil, err
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Item, error) { return readItem(row) })
	if err == nil && len(items) == 0 {
		return nil, ErrNotFound
	}
	return items, err
}

func (s *PGStore) update(ctx context.Context, id string, index int, fn edit) (Batch, Item, error) {
	var b Batch
	var i Item
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		var err error
		b, err = readBatch(tx.QueryRow(ctx, batchSelect+" FOR UPDATE", id))
		if err != nil {
			return err
		}
		old := b
		if index >= 0 {
			i, err = readItem(tx.QueryRow(ctx, itemSelect+" AND item_index=$2 FOR UPDATE", id, index))
			if err != nil {
				return err
			}
		}
		wasTerminal, pending := i.Terminal(), i.BillingPending
		if err := fn(&b, &i); err != nil {
			return err
		}
		if index >= 0 && (!wasTerminal || pending != i.BillingPending) {
			_, err = tx.Exec(ctx, `UPDATE batch_items SET status=$3,response_json=$4,error_code=$5,error_message=$6,
 attempts=$7,cost_micros=$8,updated_at=$9,lease_token=$10,billing_pending=$11,upstream=$12,status_code=$13
 WHERE batch_id=$1 AND item_index=$2`, id, index, i.Status, []byte(i.Response), i.ErrorCode, i.ErrorMessage,
				i.Attempts, i.CostMicros, i.UpdatedAt, i.Token, i.BillingPending, i.Upstream, i.StatusCode)
			if err != nil {
				return err
			}
		}
		if b == old {
			return nil
		}
		if b.Status == Canceled && old.Status != Canceled {
			_, err = tx.Exec(ctx, `UPDATE batch_items SET status='canceled',updated_at=$2,billing_pending=(status='running' AND $3)
 WHERE batch_id=$1 AND status IN ('queued','running')`, id, b.CompletedAt, b.KeyID != "")
			if err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx, `UPDATE batches SET status=$2,completed_items=$3,failed_items=$4,canceled_items=$5,
 completed_at=$6,webhook_status=$7 WHERE batch_id=$1`, id, b.Status, b.Completed, b.Failed, b.Canceled,
			pgtype.Timestamptz{Time: b.CompletedAt, Valid: !b.CompletedAt.IsZero()}, b.WebhookStatus)
		return err
	})
	return b, i, err
}

func (s *PGStore) Pending(ctx context.Context, after string, limit int) ([]Ref, error) {
	rows, err := s.db.Query(ctx, `SELECT batch_id,request_id,task_id,item_index,billing_pending FROM batch_items
 WHERE request_id>$1 AND (status IN ('queued','running') OR billing_pending) ORDER BY request_id LIMIT $2`, after, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Ref])
}
