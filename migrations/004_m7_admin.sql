ALTER TABLE api_keys ADD COLUMN IF NOT EXISTS name text NOT NULL DEFAULT '';
ALTER TABLE api_keys ADD COLUMN IF NOT EXISTS key_prefix text NOT NULL DEFAULT '';
ALTER TABLE api_keys ADD COLUMN IF NOT EXISTS created_at timestamptz NOT NULL DEFAULT now();

CREATE TABLE IF NOT EXISTS tenant_topups (
    topup_id text PRIMARY KEY,
    tenant_id text NOT NULL REFERENCES tenants,
    amount_micros bigint NOT NULL CHECK (amount_micros > 0),
    note text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS tenant_topups_by_tenant ON tenant_topups (tenant_id, created_at DESC);

CREATE TABLE IF NOT EXISTS upstream_configs (
    name text PRIMARY KEY,
    provider_type text NOT NULL DEFAULT 'openai',
    base_url text NOT NULL,
    api_key_ref text NOT NULL DEFAULT '',
    models text[] NOT NULL,
    model_map jsonb NOT NULL DEFAULT '{}'::jsonb,
    extra_headers jsonb NOT NULL DEFAULT '{}'::jsonb,
    weight integer NOT NULL CHECK (weight > 0),
    priority integer NOT NULL DEFAULT 0 CHECK (priority >= 0),
    timeout_ms bigint NOT NULL CHECK (timeout_ms > 0),
    rpm_limit bigint NOT NULL DEFAULT 0 CHECK (rpm_limit BETWEEN 0 AND 10000000000),
    tpm_limit bigint NOT NULL DEFAULT 0 CHECK (tpm_limit BETWEEN 0 AND 10000000000),
    enabled boolean NOT NULL DEFAULT true,
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS control_metadata (
    key text PRIMARY KEY,
    version bigint NOT NULL DEFAULT 1
);
INSERT INTO control_metadata(key, version) VALUES ('upstreams_version', 1), ('auth_version', 1)
ON CONFLICT DO NOTHING;

CREATE INDEX IF NOT EXISTS usage_events_by_tenant_time ON usage_events (tenant_id, created_at_unix_ms DESC);
CREATE INDEX IF NOT EXISTS usage_events_by_time ON usage_events (created_at_unix_ms DESC);
