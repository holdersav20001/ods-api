-- 038_api_idempotency_log.sql
--
-- Durable API idempotency state. This is an API-layer retry guard; Postgres
-- control tables and cp.* functions remain the lineage source of truth.

CREATE TABLE IF NOT EXISTS cp.api_idempotency_log (
    idempotency_key TEXT PRIMARY KEY,
    operation       TEXT NOT NULL,
    request_hash    TEXT NOT NULL,
    request_body    JSONB NOT NULL,
    response_body   JSONB,
    status          TEXT NOT NULL DEFAULT 'processing'
        CHECK (status IN ('processing', 'completed')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS ix_api_idempotency_log_operation_created
    ON cp.api_idempotency_log(operation, created_at DESC);
