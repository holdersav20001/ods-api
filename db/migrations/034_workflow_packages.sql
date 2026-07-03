-- 034_workflow_packages.sql
-- Store approved workflow definitions as versioned packages, together with a
-- generated OL/diagram JSON representation. Runtime run_log rows can then point
-- to the exact package version used to produce data.

CREATE TABLE IF NOT EXISTS cp.workflow_package (
    workflow_package_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    package_name        TEXT NOT NULL UNIQUE,
    domain              TEXT NOT NULL,
    description         TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS cp.workflow_package_version (
    workflow_package_version_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    workflow_package_id         UUID NOT NULL
        REFERENCES cp.workflow_package(workflow_package_id) ON DELETE CASCADE,
    version                     TEXT NOT NULL,
    canonical_package           JSONB NOT NULL,
    ol_json                     JSONB NOT NULL,
    package_hash                TEXT NOT NULL,
    ol_hash                     TEXT NOT NULL,
    status                      TEXT NOT NULL DEFAULT 'draft'
        CHECK (status IN ('draft', 'approved', 'active', 'retired')),
    approved_by                 TEXT,
    approved_at                 TIMESTAMPTZ,
    activated_at                TIMESTAMPTZ,
    retired_at                  TIMESTAMPTZ,
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (workflow_package_id, version)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_workflow_package_one_active
    ON cp.workflow_package_version(workflow_package_id)
    WHERE status = 'active';

CREATE INDEX IF NOT EXISTS ix_workflow_package_version_status
    ON cp.workflow_package_version(workflow_package_id, status);

ALTER TABLE cp.run_log
    ADD COLUMN IF NOT EXISTS workflow_package_version_id UUID
        REFERENCES cp.workflow_package_version(workflow_package_version_id);

CREATE INDEX IF NOT EXISTS ix_run_log_workflow_package_version
    ON cp.run_log(workflow_package_version_id);

CREATE OR REPLACE FUNCTION cp.upsert_workflow_package_version(
    p_package_name text,
    p_domain text,
    p_version text,
    p_canonical_package jsonb,
    p_ol_json jsonb,
    p_status text DEFAULT 'draft',
    p_description text DEFAULT NULL,
    p_approved_by text DEFAULT NULL
) RETURNS uuid
LANGUAGE plpgsql
AS $$
DECLARE
    v_package_id uuid;
    v_version_id uuid;
    v_package_hash text;
    v_ol_hash text;
BEGIN
    IF p_status NOT IN ('draft', 'approved', 'active', 'retired') THEN
        RAISE EXCEPTION 'invalid workflow package status: %', p_status;
    END IF;

    INSERT INTO cp.workflow_package(package_name, domain, description)
    VALUES (p_package_name, p_domain, p_description)
    ON CONFLICT (package_name) DO UPDATE
        SET domain = EXCLUDED.domain,
            description = COALESCE(EXCLUDED.description, cp.workflow_package.description)
    RETURNING workflow_package_id INTO v_package_id;

    v_package_hash := encode(digest(p_canonical_package::text, 'sha256'), 'hex');
    v_ol_hash := encode(digest(p_ol_json::text, 'sha256'), 'hex');

    IF p_status = 'active' THEN
        UPDATE cp.workflow_package_version
        SET status = 'retired',
            retired_at = COALESCE(retired_at, now())
        WHERE workflow_package_id = v_package_id
          AND status = 'active'
          AND version <> p_version;
    END IF;

    INSERT INTO cp.workflow_package_version(
        workflow_package_id,
        version,
        canonical_package,
        ol_json,
        package_hash,
        ol_hash,
        status,
        approved_by,
        approved_at,
        activated_at,
        retired_at
    )
    VALUES (
        v_package_id,
        p_version,
        p_canonical_package,
        p_ol_json,
        v_package_hash,
        v_ol_hash,
        p_status,
        p_approved_by,
        CASE WHEN p_status IN ('approved', 'active') THEN now() ELSE NULL END,
        CASE WHEN p_status = 'active' THEN now() ELSE NULL END,
        CASE WHEN p_status = 'retired' THEN now() ELSE NULL END
    )
    ON CONFLICT (workflow_package_id, version) DO UPDATE
        SET canonical_package = EXCLUDED.canonical_package,
            ol_json = EXCLUDED.ol_json,
            package_hash = EXCLUDED.package_hash,
            ol_hash = EXCLUDED.ol_hash,
            status = EXCLUDED.status,
            approved_by = COALESCE(EXCLUDED.approved_by, cp.workflow_package_version.approved_by),
            approved_at = CASE
                WHEN EXCLUDED.status IN ('approved', 'active')
                THEN COALESCE(cp.workflow_package_version.approved_at, now())
                ELSE cp.workflow_package_version.approved_at
            END,
            activated_at = CASE
                WHEN EXCLUDED.status = 'active'
                THEN COALESCE(cp.workflow_package_version.activated_at, now())
                ELSE cp.workflow_package_version.activated_at
            END,
            retired_at = CASE
                WHEN EXCLUDED.status = 'retired'
                THEN COALESCE(cp.workflow_package_version.retired_at, now())
                ELSE NULL
            END
    RETURNING workflow_package_version_id INTO v_version_id;

    RETURN v_version_id;
END $$;

CREATE OR REPLACE FUNCTION cp.active_workflow_package_version(
    p_package_name text
) RETURNS uuid
LANGUAGE sql
STABLE
AS $$
    SELECT wpv.workflow_package_version_id
    FROM cp.workflow_package wp
    JOIN cp.workflow_package_version wpv
      ON wpv.workflow_package_id = wp.workflow_package_id
    WHERE wp.package_name = p_package_name
      AND wpv.status = 'active'
    ORDER BY wpv.activated_at DESC NULLS LAST, wpv.created_at DESC
    LIMIT 1
$$;

CREATE OR REPLACE FUNCTION cp.bind_workflow_package_version(
    p_workflow_run_id text,
    p_workflow_package_version_id uuid
) RETURNS integer
LANGUAGE plpgsql
AS $$
DECLARE
    v_count integer;
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM cp.workflow_package_version
        WHERE workflow_package_version_id = p_workflow_package_version_id
    ) THEN
        RAISE EXCEPTION 'workflow package version % not found', p_workflow_package_version_id;
    END IF;

    UPDATE cp.run_log
    SET workflow_package_version_id = p_workflow_package_version_id
    WHERE workflow_run_id = p_workflow_run_id;

    GET DIAGNOSTICS v_count = ROW_COUNT;
    RETURN v_count;
END $$;
