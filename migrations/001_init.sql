CREATE TABLE IF NOT EXISTS tenants (
    tenant_id text PRIMARY KEY,
    balance_micros bigint NOT NULL CHECK (balance_micros >= 0),
    reserved_micros bigint NOT NULL DEFAULT 0 CHECK (reserved_micros >= 0),
    total_settled_micros bigint NOT NULL DEFAULT 0 CHECK (total_settled_micros >= 0)
);
CREATE TABLE IF NOT EXISTS api_keys (
    key_id text PRIMARY KEY,
    key_hash text UNIQUE NOT NULL CHECK (key_hash ~ '^[0-9a-f]{64}$'),
    tenant_id text NOT NULL REFERENCES tenants,
    revoked boolean NOT NULL DEFAULT false,
    rpm_limit bigint NOT NULL CHECK (rpm_limit BETWEEN 0 AND 10000000000),
    tpm_limit bigint NOT NULL CHECK (tpm_limit BETWEEN 0 AND 10000000000),
    allowed_models text[] NOT NULL DEFAULT '{}',
    UNIQUE (tenant_id,key_id)
);
CREATE TABLE IF NOT EXISTS ledger_reservations (
    request_id text PRIMARY KEY,
    tenant_id text NOT NULL,
    key_id text NOT NULL,
    model text NOT NULL,
    estimated_micros bigint NOT NULL CHECK (estimated_micros >= 0),
    state text NOT NULL CHECK (state IN ('RESERVED','SETTLED','REFUNDED')),
    actual_micros bigint NOT NULL DEFAULT 0 CHECK (actual_micros >= 0),
    prompt_tokens bigint NOT NULL DEFAULT 0,
    completion_tokens bigint NOT NULL DEFAULT 0,
    refunded_micros bigint NOT NULL DEFAULT 0,
    extra_charged_micros bigint NOT NULL DEFAULT 0,
    remaining_balance_micros bigint NOT NULL CHECK (remaining_balance_micros >= 0),
    reason text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (tenant_id,key_id) REFERENCES api_keys (tenant_id,key_id)
);
CREATE TABLE IF NOT EXISTS usage_events (
    request_id text PRIMARY KEY,
    tenant_id text NOT NULL REFERENCES tenants,
    key_id text NOT NULL,
    model text NOT NULL,
    upstream text NOT NULL,
    stream boolean NOT NULL,
    status_code integer NOT NULL,
    attempts integer NOT NULL,
    cache_status text NOT NULL,
    prompt_tokens bigint NOT NULL,
    completion_tokens bigint NOT NULL,
    total_tokens bigint NOT NULL,
    cost_micros bigint NOT NULL CHECK (cost_micros >= 0),
    ttft_ms bigint NOT NULL,
    total_ms bigint NOT NULL,
    error_code text NOT NULL,
    created_at_unix_ms bigint NOT NULL
);
CREATE INDEX IF NOT EXISTS usage_events_by_tenant ON usage_events (tenant_id);
