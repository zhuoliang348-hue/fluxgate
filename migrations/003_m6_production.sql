ALTER TABLE ledger_reservations ADD COLUMN IF NOT EXISTS expires_at timestamptz;
UPDATE ledger_reservations SET expires_at = created_at + interval '10 minutes' WHERE expires_at IS NULL;
ALTER TABLE ledger_reservations
    ALTER COLUMN expires_at SET DEFAULT (now() + interval '5 minutes'),
    ALTER COLUMN expires_at SET NOT NULL;
CREATE INDEX IF NOT EXISTS ledger_reservations_expiring
    ON ledger_reservations (expires_at) WHERE state = 'RESERVED';
CREATE INDEX IF NOT EXISTS batches_active_by_tenant
    ON batches (tenant_id) WHERE status IN ('queued','in_progress');
