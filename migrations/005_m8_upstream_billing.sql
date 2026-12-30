ALTER TABLE upstream_configs ADD COLUMN IF NOT EXISTS billing_provider text NOT NULL DEFAULT '';
ALTER TABLE upstream_configs ADD COLUMN IF NOT EXISTS billing_endpoint text NOT NULL DEFAULT '';
ALTER TABLE upstream_configs ADD COLUMN IF NOT EXISTS billing_access_key_id_ref text NOT NULL DEFAULT '';
ALTER TABLE upstream_configs ADD COLUMN IF NOT EXISTS billing_access_key_secret_ref text NOT NULL DEFAULT '';
ALTER TABLE upstream_configs ADD COLUMN IF NOT EXISTS low_balance_threshold double precision NOT NULL DEFAULT 0 CHECK (low_balance_threshold >= 0);
ALTER TABLE upstream_configs ADD COLUMN IF NOT EXISTS topup_url text NOT NULL DEFAULT '';

CREATE INDEX IF NOT EXISTS usage_events_by_upstream_time ON usage_events (upstream, created_at_unix_ms DESC);
