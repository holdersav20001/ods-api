-- 035_target_compaction_audit.sql
-- Durable audit rows for background target-storage compaction. This records
-- inactive target outputs considered for cleanup, how many physical rows were
-- removed, and the durable silver/source anchors that preserve lineage.

CREATE TABLE IF NOT EXISTS cp.target_compaction_audit (
    compaction_audit_id      BIGSERIAL PRIMARY KEY,
    compaction_run_id        UUID NOT NULL REFERENCES cp.run_log(run_id) ON DELETE CASCADE,
    domain                   TEXT NOT NULL,
    dataset                  TEXT NOT NULL,
    target_name              TEXT NOT NULL,
    business_date            DATE NOT NULL,
    inactive_output_link_id  UUID NOT NULL REFERENCES cp.lineage_link(lineage_link_id),
    rows_deleted             BIGINT NOT NULL DEFAULT 0 CHECK (rows_deleted >= 0),
    retained_anchor_links    JSONB NOT NULL DEFAULT '[]'::jsonb,
    proof                    JSONB NOT NULL DEFAULT '{}'::jsonb,
    compacted_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_target_compaction_audit_run
    ON cp.target_compaction_audit(compaction_run_id);

CREATE INDEX IF NOT EXISTS ix_target_compaction_audit_output
    ON cp.target_compaction_audit(inactive_output_link_id);

CREATE INDEX IF NOT EXISTS ix_target_compaction_audit_slice
    ON cp.target_compaction_audit(domain, dataset, business_date);
