-- 039_api_dashboard_indexes.sql
--
-- Indexes for the API-backed dashboard/read paths. These are additive and
-- intentionally match the predicates used by api.main, dashboard.server, and
-- the cp.dashboard_* / cp.developer_diagnostics functions.

-- Most dashboard/API reads start from one workflow_run_id and then fan out to
-- runs, stages, outputs, inputs, target rows, and artifacts.
CREATE INDEX IF NOT EXISTS ix_run_log_workflow_started
    ON cp.run_log (workflow_run_id, started_at, pipeline_type, dataset);

CREATE INDEX IF NOT EXISTS ix_run_log_workflow_finished_seq
    ON cp.run_log (workflow_run_id, finished_at DESC NULLS LAST, seq DESC);

-- Common fan-out reads from a run to its stages/outputs preserve chronological
-- display order.
CREATE INDEX IF NOT EXISTS ix_run_stage_log_run_started
    ON cp.run_stage_log (run_id, started_at, stage_log_id);

CREATE INDEX IF NOT EXISTS ix_lineage_link_run_created
    ON cp.lineage_link (consumer_run_id, created_at, edge_type);

-- Recursive provenance/impact walks use both directions:
-- output -> inputs and upstream output -> downstream outputs.
CREATE INDEX IF NOT EXISTS ix_lineage_edge_link_slot
    ON cp.lineage_edge (lineage_link_id, input_slot, lineage_edge_id);

CREATE INDEX IF NOT EXISTS ix_lineage_edge_upstream_output
    ON cp.lineage_edge (upstream_lineage_link_id);

-- Artifact catalogue reads filter by workflow and also list recent artifacts.
CREATE INDEX IF NOT EXISTS ix_artifact_catalogue_workflow
    ON cp.artifact_catalogue (workflow_run_id);

CREATE INDEX IF NOT EXISTS ix_artifact_catalogue_created
    ON cp.artifact_catalogue (created_at DESC, artifact_type, uri);

-- Package registry list/detail pages are small today, but these keep the API
-- filters/orderings index-supported as the registry grows.
CREATE INDEX IF NOT EXISTS ix_workflow_package_domain_name
    ON cp.workflow_package (domain, package_name);

CREATE INDEX IF NOT EXISTS ix_workflow_package_version_created
    ON cp.workflow_package_version (workflow_package_id, created_at DESC);

-- Dashboard audit status counts active visibility by producer run.
CREATE INDEX IF NOT EXISTS ix_target_visibility_producer_status
    ON ods.target_visibility (producer_run_id, status);

-- Add lineage indexes to every ODS target table that has the standard stamped
-- columns. The table list is dynamic because demos/tests create several target
-- tables over time.
DO $$
DECLARE
    r record;
BEGIN
    FOR r IN
        SELECT c.table_schema, c.table_name
        FROM information_schema.columns c
        JOIN pg_namespace n
          ON n.nspname = c.table_schema
        JOIN pg_class pc
          ON pc.relnamespace = n.oid
         AND pc.relname = c.table_name
         AND pc.relkind IN ('r', 'p')
        WHERE c.table_schema = 'ods'
          AND c.table_name <> 'target_visibility'
          AND c.column_name IN (
              '_ods_workflow_run_id',
              '_ods_output_link_id',
              '_ods_lineage_link_id'
          )
        GROUP BY c.table_schema, c.table_name
    LOOP
        IF EXISTS (
            SELECT 1
            FROM information_schema.columns c
            WHERE c.table_schema = r.table_schema
              AND c.table_name = r.table_name
              AND c.column_name = '_ods_workflow_run_id'
        ) THEN
            EXECUTE format(
                'CREATE INDEX IF NOT EXISTS %I ON %I.%I (_ods_workflow_run_id, row_id)',
                'ix_' || r.table_name || '_ods_workflow',
                r.table_schema,
                r.table_name
            );
        END IF;

        IF EXISTS (
            SELECT 1
            FROM information_schema.columns c
            WHERE c.table_schema = r.table_schema
              AND c.table_name = r.table_name
              AND c.column_name = '_ods_output_link_id'
        ) THEN
            EXECUTE format(
                'CREATE INDEX IF NOT EXISTS %I ON %I.%I (_ods_output_link_id)',
                'ix_' || r.table_name || '_ods_output',
                r.table_schema,
                r.table_name
            );
        END IF;

        IF EXISTS (
            SELECT 1
            FROM information_schema.columns c
            WHERE c.table_schema = r.table_schema
              AND c.table_name = r.table_name
              AND c.column_name = '_ods_lineage_link_id'
        ) THEN
            EXECUTE format(
                'CREATE INDEX IF NOT EXISTS %I ON %I.%I (_ods_lineage_link_id)',
                'ix_' || r.table_name || '_ods_lineage',
                r.table_schema,
                r.table_name
            );
        END IF;
    END LOOP;
END $$;
