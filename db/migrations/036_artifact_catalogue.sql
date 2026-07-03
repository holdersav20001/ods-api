-- 036_artifact_catalogue.sql
-- First-class inventory of physical/logical artefacts produced or referenced by
-- the control plane. Lineage remains the graph of what produced what;
-- artifact_catalogue is the searchable storage/evidence inventory.

CREATE TABLE IF NOT EXISTS cp.artifact_catalogue (
    artifact_id                 UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    artifact_type               TEXT NOT NULL
        CHECK (artifact_type IN (
            'raw_file',
            'curated_file',
            'silver_file',
            'canonical_file',
            'postgres_table',
            'workflow_package',
            'evidence_bundle',
            'report',
            'dlq_payload',
            'control_record',
            'other'
        )),
    artifact_role               TEXT,
    domain                      TEXT,
    dataset                     TEXT,
    business_date               DATE,
    uri                         TEXT NOT NULL,
    content_hash                TEXT NOT NULL,
    format                      TEXT,
    storage_state               TEXT NOT NULL DEFAULT 'active'
        CHECK (storage_state IN ('registered', 'active', 'inactive', 'compacted', 'archived', 'deleted')),
    workflow_run_id             TEXT,
    producer_run_id             UUID REFERENCES cp.run_log(run_id) ON DELETE SET NULL,
    output_link_id              UUID REFERENCES cp.lineage_link(lineage_link_id) ON DELETE SET NULL,
    source_file_id              UUID REFERENCES cp.file_catalogue(file_id) ON DELETE SET NULL,
    workflow_package_version_id UUID REFERENCES cp.workflow_package_version(workflow_package_version_id) ON DELETE SET NULL,
    metadata                    JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at                  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (artifact_type, uri, content_hash)
);

CREATE INDEX IF NOT EXISTS ix_artifact_catalogue_domain_dataset_date
    ON cp.artifact_catalogue(domain, dataset, business_date);

CREATE INDEX IF NOT EXISTS ix_artifact_catalogue_output_link
    ON cp.artifact_catalogue(output_link_id);

CREATE INDEX IF NOT EXISTS ix_artifact_catalogue_source_file
    ON cp.artifact_catalogue(source_file_id);

CREATE INDEX IF NOT EXISTS ix_artifact_catalogue_package
    ON cp.artifact_catalogue(workflow_package_version_id);

CREATE OR REPLACE FUNCTION cp.touch_artifact_catalogue_updated_at()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END $$;

DROP TRIGGER IF EXISTS trg_artifact_catalogue_updated_at ON cp.artifact_catalogue;
CREATE TRIGGER trg_artifact_catalogue_updated_at
BEFORE UPDATE ON cp.artifact_catalogue
FOR EACH ROW
EXECUTE FUNCTION cp.touch_artifact_catalogue_updated_at();

CREATE OR REPLACE FUNCTION cp.infer_artifact_type(
    p_uri TEXT,
    p_explicit TEXT DEFAULT NULL
)
RETURNS TEXT
LANGUAGE plpgsql
IMMUTABLE
AS $$
DECLARE
    v_uri TEXT := lower(COALESCE(p_uri, ''));
BEGIN
    IF p_explicit IS NOT NULL THEN
        RETURN p_explicit;
    END IF;
    IF v_uri LIKE 'postgres://%' THEN
        RETURN 'postgres_table';
    END IF;
    IF v_uri LIKE 'package://%' THEN
        RETURN 'workflow_package';
    END IF;
    IF v_uri LIKE 'evidence://%' THEN
        RETURN 'evidence_bundle';
    END IF;
    IF v_uri LIKE 'report://%' THEN
        RETURN 'report';
    END IF;
    IF v_uri LIKE 's3://silver/%' OR position('/silver/' IN v_uri) > 0 THEN
        RETURN 'silver_file';
    END IF;
    IF v_uri LIKE 's3://raw/%' OR position('/raw/' IN v_uri) > 0 THEN
        RETURN 'raw_file';
    END IF;
    IF v_uri LIKE '%.json' AND (position('/dlq/' IN v_uri) > 0 OR position('dlq' IN v_uri) > 0) THEN
        RETURN 'dlq_payload';
    END IF;
    RETURN 'other';
END $$;

CREATE OR REPLACE FUNCTION cp.infer_artifact_format(
    p_uri TEXT,
    p_explicit TEXT DEFAULT NULL
)
RETURNS TEXT
LANGUAGE plpgsql
IMMUTABLE
AS $$
DECLARE
    v_uri TEXT := lower(COALESCE(p_uri, ''));
BEGIN
    IF p_explicit IS NOT NULL THEN
        RETURN p_explicit;
    END IF;
    IF v_uri LIKE 'postgres://%' THEN
        RETURN 'postgres';
    END IF;
    IF v_uri LIKE '%.zip' THEN
        RETURN 'zip';
    END IF;
    IF v_uri LIKE '%.json' THEN
        RETURN 'json';
    END IF;
    IF v_uri LIKE '%.yaml' OR v_uri LIKE '%.yml' THEN
        RETURN 'yaml';
    END IF;
    IF v_uri LIKE '%.html' THEN
        RETURN 'html';
    END IF;
    IF v_uri LIKE '%.csv' THEN
        RETURN 'csv';
    END IF;
    IF v_uri LIKE '%.parquet' THEN
        RETURN 'parquet';
    END IF;
    RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION cp.register_artifact(
    p_artifact_type TEXT,
    p_artifact_role TEXT,
    p_domain TEXT,
    p_dataset TEXT,
    p_business_date DATE,
    p_uri TEXT,
    p_content_hash TEXT,
    p_format TEXT,
    p_storage_state TEXT,
    p_workflow_run_id TEXT,
    p_producer_run_id UUID,
    p_output_link_id UUID,
    p_source_file_id UUID,
    p_workflow_package_version_id UUID,
    p_metadata JSONB DEFAULT '{}'::jsonb
)
RETURNS UUID
LANGUAGE plpgsql
AS $$
DECLARE
    v_artifact_id UUID;
BEGIN
    IF p_uri IS NULL OR p_uri = '' THEN
        RAISE EXCEPTION 'artifact uri is required';
    END IF;
    IF p_content_hash IS NULL OR p_content_hash = '' THEN
        RAISE EXCEPTION 'artifact content_hash is required';
    END IF;

    INSERT INTO cp.artifact_catalogue (
        artifact_type,
        artifact_role,
        domain,
        dataset,
        business_date,
        uri,
        content_hash,
        format,
        storage_state,
        workflow_run_id,
        producer_run_id,
        output_link_id,
        source_file_id,
        workflow_package_version_id,
        metadata
    )
    VALUES (
        cp.infer_artifact_type(p_uri, p_artifact_type),
        p_artifact_role,
        p_domain,
        p_dataset,
        p_business_date,
        p_uri,
        p_content_hash,
        cp.infer_artifact_format(p_uri, p_format),
        COALESCE(p_storage_state, 'active'),
        p_workflow_run_id,
        p_producer_run_id,
        p_output_link_id,
        p_source_file_id,
        p_workflow_package_version_id,
        COALESCE(p_metadata, '{}'::jsonb)
    )
    ON CONFLICT (artifact_type, uri, content_hash)
    DO UPDATE SET
        artifact_role = COALESCE(EXCLUDED.artifact_role, cp.artifact_catalogue.artifact_role),
        domain = COALESCE(EXCLUDED.domain, cp.artifact_catalogue.domain),
        dataset = COALESCE(EXCLUDED.dataset, cp.artifact_catalogue.dataset),
        business_date = COALESCE(EXCLUDED.business_date, cp.artifact_catalogue.business_date),
        format = COALESCE(EXCLUDED.format, cp.artifact_catalogue.format),
        storage_state = EXCLUDED.storage_state,
        workflow_run_id = COALESCE(EXCLUDED.workflow_run_id, cp.artifact_catalogue.workflow_run_id),
        producer_run_id = COALESCE(EXCLUDED.producer_run_id, cp.artifact_catalogue.producer_run_id),
        output_link_id = COALESCE(EXCLUDED.output_link_id, cp.artifact_catalogue.output_link_id),
        source_file_id = COALESCE(EXCLUDED.source_file_id, cp.artifact_catalogue.source_file_id),
        workflow_package_version_id = COALESCE(
            EXCLUDED.workflow_package_version_id,
            cp.artifact_catalogue.workflow_package_version_id
        ),
        metadata = cp.artifact_catalogue.metadata || EXCLUDED.metadata,
        updated_at = now()
    RETURNING artifact_id INTO v_artifact_id;

    RETURN v_artifact_id;
END $$;

CREATE OR REPLACE FUNCTION cp.register_output_artifact(
    p_output_link_id UUID,
    p_artifact_type TEXT,
    p_edge_type TEXT,
    p_target_ref JSONB,
    p_record_count INTEGER,
    p_sink_type TEXT DEFAULT NULL,
    p_transform_version TEXT DEFAULT NULL,
    p_metadata JSONB DEFAULT '{}'::jsonb
)
RETURNS UUID
LANGUAGE plpgsql
AS $$
DECLARE
    v_run RECORD;
BEGIN
    SELECT r.workflow_run_id,
           r.run_id,
           r.domain,
           r.dataset,
           r.business_date,
           r.workflow_package_version_id
    INTO v_run
    FROM cp.lineage_link l
    JOIN cp.run_log r ON r.run_id = l.consumer_run_id
    WHERE l.lineage_link_id = p_output_link_id;

    IF NOT FOUND THEN
        RAISE EXCEPTION 'output link not found for artefact catalogue: %', p_output_link_id;
    END IF;
    IF p_target_ref IS NULL OR p_target_ref->>'path' IS NULL OR p_target_ref->>'content_hash' IS NULL THEN
        RAISE EXCEPTION 'target_ref path/content_hash are required for output artefact';
    END IF;

    RETURN cp.register_artifact(
        COALESCE(p_artifact_type, CASE WHEN p_sink_type = 'postgres' THEN 'postgres_table' ELSE NULL END),
        'lineage_output',
        v_run.domain,
        v_run.dataset,
        v_run.business_date,
        p_target_ref->>'path',
        p_target_ref->>'content_hash',
        NULL,
        'active',
        v_run.workflow_run_id,
        v_run.run_id,
        p_output_link_id,
        NULL,
        v_run.workflow_package_version_id,
        jsonb_build_object(
            'edge_type', p_edge_type,
            'sink_type', p_sink_type,
            'target_ref', p_target_ref,
            'record_count', p_record_count,
            'transform_version', p_transform_version
        ) || COALESCE(p_metadata, '{}'::jsonb)
    );
END $$;

CREATE OR REPLACE FUNCTION cp.register_workflow_package_artifact(
    p_workflow_package_version_id UUID,
    p_metadata JSONB DEFAULT '{}'::jsonb
)
RETURNS UUID
LANGUAGE plpgsql
AS $$
DECLARE
    v_pkg RECORD;
BEGIN
    SELECT wp.package_name,
           wp.domain,
           wpv.version,
           wpv.package_hash,
           wpv.ol_hash,
           wpv.status
    INTO v_pkg
    FROM cp.workflow_package_version wpv
    JOIN cp.workflow_package wp
      ON wp.workflow_package_id = wpv.workflow_package_id
    WHERE wpv.workflow_package_version_id = p_workflow_package_version_id;

    IF NOT FOUND THEN
        RAISE EXCEPTION 'workflow package version not found for artefact catalogue: %',
            p_workflow_package_version_id;
    END IF;

    RETURN cp.register_artifact(
        'workflow_package',
        'canonical_package',
        v_pkg.domain,
        NULL,
        NULL,
        'package://' || v_pkg.package_name || '/' || v_pkg.version,
        v_pkg.package_hash,
        'json',
        'active',
        NULL,
        NULL,
        NULL,
        NULL,
        p_workflow_package_version_id,
        jsonb_build_object('ol_hash', v_pkg.ol_hash, 'status', v_pkg.status)
            || COALESCE(p_metadata, '{}'::jsonb)
    );
END $$;

CREATE OR REPLACE FUNCTION cp.backfill_artifact_catalogue()
RETURNS INTEGER
LANGUAGE plpgsql
AS $$
DECLARE
    v_count INTEGER := 0;
    r RECORD;
BEGIN
    FOR r IN
        SELECT file_id, s3_raw_path, file_md5, business_date, state, domain, dataset
        FROM cp.file_catalogue
    LOOP
        PERFORM cp.register_artifact(
            'raw_file',
            'source_file',
            r.domain,
            r.dataset,
            r.business_date,
            r.s3_raw_path,
            r.file_md5,
            NULL,
            CASE WHEN r.state = 'loaded' THEN 'active' ELSE 'registered' END,
            NULL,
            NULL,
            NULL,
            r.file_id,
            NULL,
            jsonb_build_object('backfilled', true, 'file_state', r.state)
        );
        v_count := v_count + 1;
    END LOOP;

    FOR r IN
        SELECT lineage_link_id, edge_type, target_ref, record_count, sink_type, transform_version
        FROM cp.lineage_link
        WHERE target_ref ? 'path'
          AND target_ref ? 'content_hash'
    LOOP
        PERFORM cp.register_output_artifact(
            r.lineage_link_id,
            CASE WHEN r.sink_type = 'postgres' THEN 'postgres_table' ELSE NULL END,
            r.edge_type,
            r.target_ref,
            r.record_count,
            r.sink_type,
            r.transform_version,
            jsonb_build_object('backfilled', true)
        );
        v_count := v_count + 1;
    END LOOP;

    FOR r IN
        SELECT workflow_package_version_id
        FROM cp.workflow_package_version
    LOOP
        PERFORM cp.register_workflow_package_artifact(
            r.workflow_package_version_id,
            jsonb_build_object('backfilled', true)
        );
        v_count := v_count + 1;
    END LOOP;

    RETURN v_count;
END $$;

CREATE OR REPLACE FUNCTION cp.dashboard_artifact_catalogue(
    p_workflow_run_ids TEXT[] DEFAULT NULL,
    p_run_ids UUID[] DEFAULT NULL,
    p_link_ids UUID[] DEFAULT NULL,
    p_file_ids UUID[] DEFAULT NULL,
    p_package_ids UUID[] DEFAULT NULL
)
RETURNS TABLE (
    artifact_id TEXT,
    artifact_type TEXT,
    artifact_role TEXT,
    domain TEXT,
    dataset TEXT,
    business_date TEXT,
    uri TEXT,
    content_hash TEXT,
    format TEXT,
    storage_state TEXT,
    workflow_run_id TEXT,
    producer_run_id TEXT,
    output_link_id TEXT,
    source_file_id TEXT,
    workflow_package_version_id TEXT,
    metadata JSONB,
    created_at TEXT,
    updated_at TEXT
)
LANGUAGE sql
STABLE
AS $$
    SELECT a.artifact_id::text,
           a.artifact_type,
           a.artifact_role,
           a.domain,
           a.dataset,
           a.business_date::text,
           a.uri,
           a.content_hash,
           a.format,
           a.storage_state,
           a.workflow_run_id,
           a.producer_run_id::text,
           a.output_link_id::text,
           a.source_file_id::text,
           a.workflow_package_version_id::text,
           a.metadata,
           a.created_at::text,
           a.updated_at::text
    FROM cp.artifact_catalogue a
    WHERE (p_workflow_run_ids IS NOT NULL AND a.workflow_run_id = ANY(p_workflow_run_ids))
       OR (p_run_ids IS NOT NULL AND a.producer_run_id = ANY(p_run_ids))
       OR (p_link_ids IS NOT NULL AND a.output_link_id = ANY(p_link_ids))
       OR (p_file_ids IS NOT NULL AND a.source_file_id = ANY(p_file_ids))
       OR (p_package_ids IS NOT NULL AND a.workflow_package_version_id = ANY(p_package_ids))
    ORDER BY a.created_at, a.artifact_type, a.uri;
$$;

CREATE OR REPLACE FUNCTION cp.artifact_detail(
    p_artifact_id UUID
)
RETURNS TABLE (
    artifact_id TEXT,
    artifact_type TEXT,
    artifact_role TEXT,
    domain TEXT,
    dataset TEXT,
    business_date TEXT,
    uri TEXT,
    content_hash TEXT,
    format TEXT,
    storage_state TEXT,
    workflow_run_id TEXT,
    producer_run_id TEXT,
    output_link_id TEXT,
    source_file_id TEXT,
    workflow_package_version_id TEXT,
    metadata JSONB,
    created_at TEXT,
    updated_at TEXT
)
LANGUAGE sql
STABLE
AS $$
    SELECT a.artifact_id::text,
           a.artifact_type,
           a.artifact_role,
           a.domain,
           a.dataset,
           a.business_date::text,
           a.uri,
           a.content_hash,
           a.format,
           a.storage_state,
           a.workflow_run_id,
           a.producer_run_id::text,
           a.output_link_id::text,
           a.source_file_id::text,
           a.workflow_package_version_id::text,
           a.metadata,
           a.created_at::text,
           a.updated_at::text
    FROM cp.artifact_catalogue a
    WHERE a.artifact_id = p_artifact_id;
$$;
