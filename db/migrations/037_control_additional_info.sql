-- 037_control_additional_info.sql
--
-- Add an application-owned extension point to every control-plane table.
-- The column is intentionally generic JSONB so producers/orchestrators can
-- attach non-contract metadata without changing the canonical schema.

DO $$
DECLARE
    v_table text;
    v_constraint text;
BEGIN
    FOREACH v_table IN ARRAY ARRAY[
        'edge_type',
        'dataset_config',
        'file_catalogue',
        'run_log',
        'run_stage_log',
        'lineage_link',
        'lineage_edge',
        'reconciliation_log',
        'dlq',
        'schema_contract',
        'workflow_package',
        'workflow_package_version',
        'target_compaction_audit',
        'artifact_catalogue'
    ]
    LOOP
        IF to_regclass(format('cp.%I', v_table)) IS NULL THEN
            CONTINUE;
        END IF;

        EXECUTE format(
            'ALTER TABLE cp.%I ADD COLUMN IF NOT EXISTS additional_info jsonb NOT NULL DEFAULT ''{}''::jsonb',
            v_table
        );

        v_constraint := 'ck_' || v_table || '_additional_info_object';
        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint c
            WHERE c.conname = v_constraint
              AND c.conrelid = format('cp.%I', v_table)::regclass
        ) THEN
            EXECUTE format(
                'ALTER TABLE cp.%I ADD CONSTRAINT %I CHECK (jsonb_typeof(additional_info) = ''object'')',
                v_table,
                v_constraint
            );
        END IF;
    END LOOP;
END $$;

