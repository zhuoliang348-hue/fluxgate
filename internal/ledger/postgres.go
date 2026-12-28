package ledger

import (
	"context"
	"errors"

	"github.com/fluxgate/fluxgate/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type pool interface {
	Begin(context.Context) (pgx.Tx, error)
	QueryRow(context.Context, string, ...any) pgx.Row
	SendBatch(context.Context, *pgx.Batch) pgx.BatchResults
}

type PGStore struct{ db pool }

func NewPGStore(db *pgxpool.Pool) *PGStore                { return &PGStore{db} }
func Migrate(ctx context.Context, db *pgxpool.Pool) error { return migrations.Migrate(ctx, db) }

func dbError(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		switch pg.Code {
		case "23505":
			return ErrConflict
		case "23503":
			return ErrNotFound
		}
	}
	return err
}

func (s *PGStore) SeedKey(ctx context.Context, hash string, k Key) error {
	if !validKey(hash, k) {
		return ErrInvalid
	}
	return dbError(pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO tenants(tenant_id,balance_micros) VALUES($1,$2) ON CONFLICT DO NOTHING`, k.TenantID, k.BalanceMicros); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `INSERT INTO api_keys(key_hash,tenant_id,key_id,revoked,rpm_limit,tpm_limit,allowed_models)
    VALUES($1,$2,$3,$4,$5,$6,coalesce($7::text[],'{}')) ON CONFLICT (key_hash) DO UPDATE
    SET revoked=excluded.revoked,rpm_limit=excluded.rpm_limit,tpm_limit=excluded.tpm_limit,allowed_models=excluded.allowed_models
    WHERE api_keys.key_id=excluded.key_id AND api_keys.tenant_id=excluded.tenant_id`,
			hash, k.TenantID, k.KeyID, k.Revoked, k.RPMLimit, k.TPMLimit, k.AllowedModels)
		if err == nil && tag.RowsAffected() == 0 {
			return ErrConflict
		}
		return err
	}))
}

func (s *PGStore) ValidateAPIKey(ctx context.Context, hash string) (Key, error) {
	var k Key
	err := s.db.QueryRow(ctx, `SELECT tenant_id,key_id,revoked,rpm_limit,tpm_limit,balance_micros,allowed_models
 FROM api_keys JOIN tenants USING(tenant_id) WHERE key_hash=$1`, hash).
		Scan(&k.TenantID, &k.KeyID, &k.Revoked, &k.RPMLimit, &k.TPMLimit, &k.BalanceMicros, &k.AllowedModels)
	return k, dbError(err)
}

func (s *PGStore) GetTenantBalance(ctx context.Context, tenant string) (Balance, error) {
	var b Balance
	err := s.db.QueryRow(ctx, `SELECT balance_micros,reserved_micros,total_settled_micros,
 (SELECT count(*) FROM usage_events WHERE tenant_id=$1) FROM tenants WHERE tenant_id=$1`, tenant).
		Scan(&b.BalanceMicros, &b.ReservedMicros, &b.TotalSettledMicros, &b.UsageEventCount)
	return b, dbError(err)
}

func lockBalance(ctx context.Context, tx pgx.Tx, tenant, key string) (Balance, error) {
	var b Balance
	err := tx.QueryRow(ctx, `SELECT balance_micros,reserved_micros,total_settled_micros
 FROM tenants JOIN api_keys USING(tenant_id) WHERE tenant_id=$1 AND key_id=$2 FOR UPDATE OF tenants`, tenant, key).
		Scan(&b.BalanceMicros, &b.ReservedMicros, &b.TotalSettledMicros)
	return b, err
}

func saveBalance(ctx context.Context, tx pgx.Tx, tenant string, b Balance) error {
	_, err := tx.Exec(ctx, `UPDATE tenants SET balance_micros=$2,reserved_micros=$3,total_settled_micros=$4 WHERE tenant_id=$1`,
		tenant, b.BalanceMicros, b.ReservedMicros, b.TotalSettledMicros)
	return err
}

const receiptSQL = `SELECT tenant_id,key_id,model,estimated_micros,state,remaining_balance_micros,refunded_micros,extra_charged_micros
 FROM ledger_reservations WHERE request_id=$1`

func readReceipt(row pgx.Row) (reservation, error) {
	var r reservation
	err := row.Scan(&r.Tenant, &r.Key, &r.Model, &r.Estimate, &r.State, &r.RemainingBalanceMicros, &r.RefundedMicros, &r.ExtraChargedMicros)
	return r, err
}

func (s *PGStore) Reserve(ctx context.Context, id, tenant, key, model string, estimate int64) (Result, error) {
	if id == "" || model == "" || estimate < 0 {
		return Result{}, ErrInvalid
	}
	var out Result
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		b, err := lockBalance(ctx, tx, tenant, key)
		if err != nil {
			return err
		}
		// The tenant lock serializes concurrent first reservations. Do not acquire
		// a second row lock on replay: terminal writes lock the receipt first.
		old, err := readReceipt(tx.QueryRow(ctx, receiptSQL, id))
		if err == nil {
			out, err = old.duplicate(tenant, key, model, estimate)
			return err
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		r := reservation{Estimate: estimate}
		if err := r.reserve(&b); err != nil {
			out.RemainingBalanceMicros = b.BalanceMicros
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO ledger_reservations(request_id,tenant_id,key_id,model,estimated_micros,state,remaining_balance_micros)
   VALUES($1,$2,$3,$4,$5,'RESERVED',$6)`, id, tenant, key, model, estimate, b.BalanceMicros)
		if err != nil {
			return err
		}
		out = r.Result
		return saveBalance(ctx, tx, tenant, b)
	})
	return out, dbError(err)
}

func (s *PGStore) Settle(ctx context.Context, id string, actual, prompt, completion int64) (Result, error) {
	return s.finish(ctx, id, settled, actual, prompt, completion, "")
}

func (s *PGStore) Refund(ctx context.Context, id, reason string) (Result, error) {
	return s.finish(ctx, id, refunded, 0, 0, 0, reason)
}

func (s *PGStore) finish(ctx context.Context, id, state string, actual, prompt, completion int64, reason string) (Result, error) {
	if actual < 0 || prompt < 0 || completion < 0 {
		return Result{}, ErrInvalid
	}
	var out Result
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		r, err := readReceipt(tx.QueryRow(ctx, receiptSQL+" FOR UPDATE", id))
		if err != nil {
			return err
		}
		if r.State == reserved {
			b, err := lockBalance(ctx, tx, r.Tenant, r.Key)
			if err != nil {
				return err
			}
			r.finish(&b, state, actual, prompt, completion, reason)
			_, err = tx.Exec(ctx, `UPDATE ledger_reservations SET state=$2,actual_micros=$3,prompt_tokens=$4,completion_tokens=$5,
    refunded_micros=$6,extra_charged_micros=$7,remaining_balance_micros=$8,reason=$9 WHERE request_id=$1`,
				id, state, actual, prompt, completion, r.RefundedMicros, r.ExtraChargedMicros, r.RemainingBalanceMicros, reason)
			if err != nil {
				return err
			}
			if err = saveBalance(ctx, tx, r.Tenant, b); err != nil {
				return err
			}
		}
		out = r.terminal(state)
		return nil
	})
	return out, dbError(err)
}

// SendBatch pipelines all inserts in one implicit transaction and round trip.
func (s *PGStore) IngestUsageBatch(ctx context.Context, events []*UsageEvent) (int64, error) {
	if !validEvents(events) {
		return 0, ErrInvalid
	}
	if len(events) == 0 {
		return 0, nil
	}
	batch := new(pgx.Batch)
	var n int64
	for _, e := range events {
		batch.Queue(`INSERT INTO usage_events(request_id,tenant_id,key_id,model,upstream,stream,status_code,attempts,cache_status,
   prompt_tokens,completion_tokens,total_tokens,cost_micros,ttft_ms,total_ms,error_code,created_at_unix_ms)
   VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17) ON CONFLICT (request_id) DO NOTHING`,
			e.RequestId, e.TenantId, e.KeyId, e.Model, e.Upstream, e.Stream, e.StatusCode, e.Attempts, e.CacheStatus,
			e.PromptTokens, e.CompletionTokens, e.TotalTokens, e.CostMicros, e.TtftMs, e.TotalMs, e.ErrorCode, e.CreatedAtUnixMs).
			Exec(func(tag pgconn.CommandTag) error { n += tag.RowsAffected(); return nil })
	}
	if err := s.db.SendBatch(ctx, batch).Close(); err != nil {
		return 0, dbError(err)
	}
	return n, nil
}
