CREATE TABLE IF NOT EXISTS batches (
    batch_id text PRIMARY KEY,
    idempotency_key text NOT NULL DEFAULT '',
    tenant_id text NOT NULL,
    key_id text NOT NULL,
    status text NOT NULL CHECK (status IN ('queued','in_progress','completed','failed','canceled')),
    priority text NOT NULL CHECK (priority IN ('high','default','low')),
    max_retries integer NOT NULL CHECK (max_retries > 0),
    total_items integer NOT NULL CHECK (total_items > 0),
    completed_items integer NOT NULL DEFAULT 0 CHECK (completed_items >= 0),
    failed_items integer NOT NULL DEFAULT 0 CHECK (failed_items >= 0),
    canceled_items integer NOT NULL DEFAULT 0 CHECK (canceled_items >= 0),
    webhook_url text NOT NULL DEFAULT '',
    webhook_status text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    CHECK (completed_items + failed_items + canceled_items <= total_items)
);
CREATE UNIQUE INDEX IF NOT EXISTS batches_idempotency ON batches(tenant_id,idempotency_key)
    WHERE idempotency_key <> '';

CREATE TABLE IF NOT EXISTS batch_items (
    batch_id text NOT NULL REFERENCES batches ON DELETE CASCADE,
    item_index integer NOT NULL CHECK (item_index >= 0),
    request_id text UNIQUE NOT NULL CHECK (request_id = 'batch:' || batch_id || ':item:' || item_index),
    task_id text NOT NULL,
    model text NOT NULL,
    request_json json NOT NULL,
    status text NOT NULL CHECK (status IN ('queued','running','completed','failed','canceled')),
    response_json json,
    error_code text NOT NULL DEFAULT '',
    error_message text NOT NULL DEFAULT '',
    attempts integer NOT NULL DEFAULT 0,
    cost_micros bigint NOT NULL DEFAULT 0 CHECK (cost_micros >= 0),
    updated_at timestamptz NOT NULL DEFAULT now(),
    lease_token bigint NOT NULL DEFAULT 0,
    billing_pending boolean NOT NULL DEFAULT false,
    upstream text NOT NULL DEFAULT '',
    status_code integer NOT NULL DEFAULT 0,
    PRIMARY KEY (batch_id,item_index)
);
CREATE INDEX IF NOT EXISTS batch_repair ON batch_items(request_id)
    WHERE status IN ('queued','running') OR billing_pending;
