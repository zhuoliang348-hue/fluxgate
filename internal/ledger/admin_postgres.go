package ledger

import (
	"context"
	"errors"

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
	"github.com/jackc/pgx/v5"
)

const timestampMS = `floor(extract(epoch from created_at)*1000)::bigint`
const keyCols = `key_id,key_prefix,name,tenant_id,revoked,rpm_limit,tpm_limit,allowed_models,` + timestampMS + ` AS created_at_unix_ms`
const topupCols = `topup_id,tenant_id,amount_micros,note,` + timestampMS + ` AS created_at_unix_ms`

func bump(ctx context.Context, tx pgx.Tx, key string, version *int64) error {
	return tx.QueryRow(ctx, `UPDATE control_metadata SET version=version+1 WHERE key=$1 RETURNING version`, key).Scan(version)
}

func (s *PGStore) CreateAPIKey(ctx context.Context, in *pb.CreateAPIKeyRequest) (*pb.CreateAPIKeyResponse, error) {
	out, hash, err := issue(in)
	if err != nil {
		return nil, err
	}
	k := out.KeyInfo
	err = pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO tenants(tenant_id,balance_micros) VALUES($1,$2) ON CONFLICT DO NOTHING`, k.TenantId, in.InitialBalanceMicros); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `INSERT INTO api_keys(key_id,key_hash,tenant_id,name,key_prefix,rpm_limit,tpm_limit,allowed_models)
 VALUES($1,$2,$3,$4,$5,$6,$7,coalesce($8::text[],'{}')) RETURNING `+timestampMS, k.KeyId, hash, k.TenantId, k.Name, k.KeyPrefix, k.RpmLimit, k.TpmLimit, k.AllowedModels).Scan(&k.CreatedAtUnixMs); err != nil {
			return err
		}
		return bump(ctx, tx, "auth_version", new(int64))
	})
	if err != nil {
		return nil, dbError(err)
	}
	return out, nil
}

func (s *PGStore) ListAPIKeys(ctx context.Context, in *pb.ListAPIKeysRequest) (*pb.ListAPIKeysResponse, error) {
	out := new(pb.ListAPIKeysResponse)
	err := s.db.QueryRow(ctx, `SELECT jsonb_agg(k ORDER BY key_id) FROM (SELECT `+keyCols+` FROM api_keys WHERE $1='' OR tenant_id=$1) k`, in.TenantId).Scan(&out.Keys)
	return out, dbError(err)
}

func (s *PGStore) UpdateAPIKey(ctx context.Context, in *pb.UpdateAPIKeyRequest) (*pb.UpdateAPIKeyResponse, error) {
	k := new(pb.APIKeyInfo)
	out := &pb.UpdateAPIKeyResponse{KeyInfo: k}
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT `+keyCols+` FROM api_keys WHERE key_id=$1 FOR UPDATE`, in.KeyId).Scan(&k.KeyId, &k.KeyPrefix, &k.Name, &k.TenantId, &k.Revoked, &k.RpmLimit, &k.TpmLimit, &k.AllowedModels, &k.CreatedAtUnixMs); err != nil {
			return err
		}
		if err := patchKey(k, in); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE api_keys SET revoked=$2,rpm_limit=$3,tpm_limit=$4,allowed_models=coalesce($5::text[],'{}'),name=$6 WHERE key_id=$1`,
			k.KeyId, k.Revoked, k.RpmLimit, k.TpmLimit, k.AllowedModels, k.Name); err != nil {
			return err
		}
		return bump(ctx, tx, "auth_version", &out.AuthVersion)
	})
	return out, dbError(err)
}

func (s *PGStore) ListTenants(ctx context.Context, _ *pb.ListTenantsRequest) (*pb.ListTenantsResponse, error) {
	out := new(pb.ListTenantsResponse)
	err := s.db.QueryRow(ctx, `SELECT jsonb_agg(t ORDER BY tenant_id) FROM (
 SELECT tenant_id,balance_micros,reserved_micros,total_settled_micros,
 (SELECT count(*) FROM usage_events e WHERE e.tenant_id=a.tenant_id) usage_event_count,
 (SELECT count(*) FROM api_keys k WHERE k.tenant_id=a.tenant_id AND NOT revoked) active_key_count
 FROM tenants a) t`).Scan(&out.Tenants)
	return out, dbError(err)
}

func (s *PGStore) TopUpTenant(ctx context.Context, in *pb.TopUpTenantRequest) (*pb.TopUpTenantResponse, error) {
	if !validTopUp(in) {
		return nil, ErrInvalid
	}
	var out *pb.TopUpTenantResponse
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		var balance, held int64
		if err := tx.QueryRow(ctx, `SELECT balance_micros,reserved_micros FROM tenants WHERE tenant_id=$1 FOR UPDATE`, in.TenantId).Scan(&balance, &held); err != nil {
			return err
		}
		old := new(pb.TopUp)
		err := tx.QueryRow(ctx, `SELECT `+topupCols+` FROM tenant_topups WHERE topup_id=$1`, in.TopupId).Scan(&old.TopupId, &old.TenantId, &old.AmountMicros, &old.Note, &old.CreatedAtUnixMs)
		if errors.Is(err, pgx.ErrNoRows) {
			old = nil
		} else if err != nil {
			return err
		}
		out, err = credit(in, balance, held, old, 0)
		if err != nil || !out.Applied {
			return err
		}
		// A concurrent insert for a different tenant hits the global unique
		// constraint. dbError maps that rollback to ErrConflict.
		if err = tx.QueryRow(ctx, `INSERT INTO tenant_topups(topup_id,tenant_id,amount_micros,note) VALUES($1,$2,$3,$4) RETURNING `+timestampMS, in.TopupId, in.TenantId, in.AmountMicros, in.Note).Scan(&out.Topup.CreatedAtUnixMs); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE tenants SET balance_micros=$2 WHERE tenant_id=$1`, in.TenantId, out.BalanceMicros)
		return err
	})
	if err != nil {
		return nil, dbError(err)
	}
	return out, nil
}

func (s *PGStore) ListTopUps(ctx context.Context, in *pb.ListTopUpsRequest) (*pb.ListTopUpsResponse, error) {
	if in.Limit < 0 {
		return nil, ErrInvalid
	}
	out := new(pb.ListTopUpsResponse)
	err := s.db.QueryRow(ctx, `SELECT jsonb_agg(t ORDER BY created_at_unix_ms DESC,topup_id) FROM (SELECT `+topupCols+` FROM tenant_topups WHERE tenant_id=$1 ORDER BY created_at_unix_ms DESC,topup_id LIMIT $2) t`, in.TenantId, topupLimit(in.Limit)).Scan(&out.Topups)
	return out, dbError(err)
}

func (s *PGStore) GetConfigVersions(ctx context.Context, _ *pb.GetConfigVersionsRequest) (*pb.GetConfigVersionsResponse, error) {
	out := new(pb.GetConfigVersionsResponse)
	err := s.db.QueryRow(ctx, `SELECT (SELECT version FROM control_metadata WHERE key='upstreams_version'), (SELECT version FROM control_metadata WHERE key='auth_version')`).Scan(&out.UpstreamsVersion, &out.AuthVersion)
	return out, dbError(err)
}

// One statement gives readers a consistent pair even during another edit.
const listUpstreamsSQL = `SELECT version,(SELECT jsonb_agg(to_jsonb(u)-'updated_at' ORDER BY name) FROM upstream_configs u)
 FROM control_metadata WHERE key='upstreams_version'`

func (s *PGStore) ListUpstreams(ctx context.Context, _ *pb.ListUpstreamsRequest) (*pb.ListUpstreamsResponse, error) {
	out := new(pb.ListUpstreamsResponse)
	err := s.db.QueryRow(ctx, listUpstreamsSQL).Scan(&out.Version, &out.Upstreams)
	return out, dbError(err)
}

const upsertSQL = `INSERT INTO upstream_configs(name,provider_type,base_url,api_key_ref,models,model_map,extra_headers,weight,priority,timeout_ms,rpm_limit,tpm_limit,enabled,
 billing_provider,billing_endpoint,billing_access_key_id_ref,billing_access_key_secret_ref,low_balance_threshold,topup_url)
 VALUES($1,$2,$3,$4,$5,coalesce($6::jsonb,'{}'),coalesce($7::jsonb,'{}'),$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19)
 ON CONFLICT(name) DO UPDATE SET provider_type=excluded.provider_type,base_url=excluded.base_url,api_key_ref=excluded.api_key_ref,
 models=excluded.models,model_map=excluded.model_map,extra_headers=excluded.extra_headers,weight=excluded.weight,
 billing_provider=excluded.billing_provider,billing_endpoint=excluded.billing_endpoint,
 billing_access_key_id_ref=excluded.billing_access_key_id_ref,billing_access_key_secret_ref=excluded.billing_access_key_secret_ref,
 low_balance_threshold=excluded.low_balance_threshold,topup_url=excluded.topup_url,
 priority=excluded.priority,timeout_ms=excluded.timeout_ms,rpm_limit=excluded.rpm_limit,tpm_limit=excluded.tpm_limit,enabled=excluded.enabled,updated_at=now()`

func (s *PGStore) change(ctx context.Context, c topologyChange) (*pb.UpsertUpstreamResponse, error) {
	out := new(pb.UpsertUpstreamResponse)
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		// Serialize check-and-write even for two different last enabled rows.
		if err := bump(ctx, tx, "upstreams_version", &out.Version); err != nil {
			return err
		}
		var current []*pb.UpstreamRecord
		if err := tx.QueryRow(ctx, listUpstreamsSQL).Scan(&out.Version, &current); err != nil {
			return err
		}
		next, updated, err := c.apply(current)
		if err != nil {
			return err
		}
		out.Upstream = updated
		if len(current) != 0 && c.del != nil {
			_, err = tx.Exec(ctx, `DELETE FROM upstream_configs WHERE name=$1`, c.del.Name)
			return err
		}
		if len(current) != 0 {
			next = []*pb.UpstreamRecord{updated}
		}
		for _, u := range next {
			if _, err = tx.Exec(ctx, upsertSQL, u.Name, u.ProviderType, u.BaseUrl, u.ApiKeyRef, u.Models, u.ModelMap, u.ExtraHeaders,
				u.Weight, u.Priority, u.TimeoutMs, u.RpmLimit, u.TpmLimit, u.Enabled, u.BillingProvider, u.BillingEndpoint,
				u.BillingAccessKeyIdRef, u.BillingAccessKeySecretRef, u.LowBalanceThreshold, u.TopupUrl); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, dbError(err)
	}
	return out, nil
}

func (s *PGStore) UpsertUpstream(ctx context.Context, in *pb.UpsertUpstreamRequest) (*pb.UpsertUpstreamResponse, error) {
	return s.change(ctx, topologyChange{put: in})
}

func (s *PGStore) DeleteUpstream(ctx context.Context, in *pb.DeleteUpstreamRequest) (*pb.DeleteUpstreamResponse, error) {
	out, err := s.change(ctx, topologyChange{del: in})
	if err != nil {
		return nil, err
	}
	return &pb.DeleteUpstreamResponse{Version: out.Version}, nil
}
