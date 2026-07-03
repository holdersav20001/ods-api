"""Live dashboard server backed by the ODS Postgres control plane.

This serves the existing static dashboard files and provides /api/snapshot,
which returns the same shape as the committed JSON snapshots, built from live
cp.* and ods.* tables.
"""
from __future__ import annotations

import datetime as dt
import csv
import hashlib
import io
import json
import mimetypes
import pathlib
import re
import urllib.parse
import uuid
import zipfile
from html import escape
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from control import artifacts
from control.db import connect


ROOT = pathlib.Path(__file__).resolve().parent
REPO_ROOT = ROOT.parent
TRACE_SQL = (REPO_ROOT / "control" / "queries" / "trace_row.sql").read_text()
HOST = "127.0.0.1"
PORT = 8099


def rows_as_dicts(cursor) -> list[dict[str, Any]]:
    cols = [desc.name for desc in cursor.description]
    return [dict(zip(cols, row)) for row in cursor.fetchall()]


def jsonify(value: Any) -> Any:
    if isinstance(value, (uuid.UUID, dt.date, dt.datetime)):
        return str(value)
    if isinstance(value, list):
        return [jsonify(item) for item in value]
    if isinstance(value, dict):
        return {key: jsonify(item) for key, item in value.items()}
    return value


def html_text(value: Any) -> str:
    if value is None:
        return "-"
    if isinstance(value, (dict, list)):
        return escape(json.dumps(jsonify(value), indent=2))
    return escape(str(value))


def sql_identifier(name: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError(f"unsafe SQL identifier: {name!r}")
    return f'"{name}"'


def dashboard_target_tables(conn, workflow_run_ids: list[str]) -> list[str]:
    rows = rows_as_dicts(conn.execute(
        """
        SELECT c.table_name
        FROM information_schema.columns c
        WHERE c.table_schema = 'ods'
          AND c.column_name IN (
              'row_id',
              'payload',
              '_ods_workflow_run_id',
              '_ods_lineage_link_id',
              '_ods_output_link_id'
          )
        GROUP BY c.table_name
        HAVING count(DISTINCT c.column_name) = 5
        ORDER BY c.table_name
        """
    ))
    tables = []
    for row in rows:
        table = row["table_name"]
        count = conn.execute(
            f"""
            SELECT count(*)
            FROM ods.{sql_identifier(table)}
            WHERE _ods_workflow_run_id = ANY(%s)
            """,
            (workflow_run_ids,),
        ).fetchone()[0]
        if count:
            tables.append(table)
    return tables


def live_executions(conn, domain: str | None) -> list[dict[str, Any]]:
    params: list[Any] = []
    where = ""
    if domain:
        where = "WHERE domain = %s"
        params.append(domain)
    rows = rows_as_dicts(conn.execute(
        f"""
        SELECT
            workflow_run_id,
            min(business_date)::text AS business_date,
            min(domain) AS domain,
            bool_or(trigger_type = 'replay' OR replay_of_run_id IS NOT NULL) AS has_replay,
            min(started_at)::text AS first_started_at,
            max(finished_at)::text AS last_finished_at,
            array_agg(DISTINCT dataset ORDER BY dataset) AS datasets,
            array_agg(DISTINCT pipeline_type ORDER BY pipeline_type) AS pipeline_types
        FROM cp.run_log
        {where}
        GROUP BY workflow_run_id
        ORDER BY min(started_at), workflow_run_id
        """,
        tuple(params),
    ))
    executions = []
    normal_by_date: dict[str, str] = {}
    for row in rows:
        execution_type = "refeed" if row["has_replay"] else "normal"
        if row["domain"] == "true_merge":
            execution_type = "true_merge"
        if row["domain"] == "silver_merge":
            execution_type = "silver_merge"
        business_date = row["business_date"]
        refeed_of = normal_by_date.get(business_date) if execution_type == "refeed" else None
        if execution_type == "normal":
            normal_by_date.setdefault(business_date, row["workflow_run_id"])
        datasets = ", ".join(row["datasets"] or [])
        description = f"{business_date} {execution_type} load ({datasets})"
        if row["domain"] == "true_merge":
            description = f"{business_date} true incremental merge batch ({datasets})"
        if row["domain"] == "silver_merge":
            description = f"{business_date} silver-backed business-date merge ({datasets})"
        executions.append({
            "workflow_run_id": row["workflow_run_id"],
            "business_date": business_date,
            "execution_type": execution_type,
            "refeed_of_workflow_run_id": refeed_of,
            "description": description,
            "first_started_at": row["first_started_at"],
            "last_finished_at": row["last_finished_at"],
        })
    return executions


def build_live_snapshot(domain: str | None = None) -> dict[str, Any]:
    with connect() as conn:
        executions = live_executions(conn, domain)
        workflow_run_ids = [row["workflow_run_id"] for row in executions]
        if not workflow_run_ids:
            return jsonify({
                "workflow_run_id": None,
                "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
                "scenario": {"source": "live-postgres", "domain": domain or "all"},
                "executions": [],
                "runs": [],
                "links": [],
                "files": [],
                "artifacts": [],
                "tables": {},
                "traces": {},
                "audit_status": {
                    "unbound_run_count": 0,
                    "package_diagnostic_count": 0,
                    "package_error_count": 0,
                    "open_dlq_count": 0,
                    "resolved_dlq_count": 0,
                    "compaction_audit_count": 0,
                    "active_visibility_count": 0,
                },
            })

        runs = rows_as_dicts(conn.execute(
            """
            SELECT run_id::text, workflow_run_id, pipeline_type, domain, dataset,
                   business_date::text, trigger_type, status, record_count_in,
                   record_count_out, replay_of_run_id::text,
                   workflow_package_version_id::text,
                   started_at::text, finished_at::text,
                   orchestrator_type, orchestrator_dag_id, orchestrator_run_id,
                   orchestrator_task_id, orchestrator_try_number,
                   orchestrator_map_index, orchestrator_url, orchestrator_payload
            FROM cp.run_log
            WHERE workflow_run_id = ANY(%s)
            ORDER BY workflow_run_id, started_at, pipeline_type, dataset
            """,
            (workflow_run_ids,),
        ))
        run_ids = [row["run_id"] for row in runs]

        stages_by_run = {run_id: [] for run_id in run_ids}
        if run_ids:
            for row in rows_as_dicts(conn.execute(
                """
                SELECT run_id::text, stage, attempt, status, record_count_in,
                       record_count_out, metrics, started_at::text, finished_at::text
                FROM cp.run_stage_log
                WHERE run_id = ANY(%s::uuid[])
                ORDER BY started_at, stage_log_id
                """,
                (run_ids,),
            )):
                stages_by_run[row.pop("run_id")].append(row)

        links = rows_as_dicts(conn.execute(
            """
            SELECT l.lineage_link_id::text, l.lineage_link_id::text AS output_link_id,
                   l.consumer_run_id::text, r.workflow_run_id, l.edge_type,
                   l.sink_type, l.target_ref, l.transform_version,
                   l.record_count, l.created_at::text
            FROM cp.lineage_link l
            JOIN cp.run_log r ON r.run_id = l.consumer_run_id
            WHERE r.workflow_run_id = ANY(%s)
            ORDER BY r.workflow_run_id, l.created_at, l.edge_type
            """,
            (workflow_run_ids,),
        ))
        link_ids = [row["lineage_link_id"] for row in links]

        edges_by_link = {link_id: [] for link_id in link_ids}
        if link_ids:
            for row in rows_as_dicts(conn.execute(
                """
                SELECT lineage_link_id::text, lineage_edge_id::text,
                       lineage_edge_id::text AS input_edge_id,
                       upstream_run_id::text, upstream_lineage_link_id::text,
                       upstream_lineage_link_id::text AS upstream_output_link_id,
                       source_file_id::text, input_slot, edge_type, source_ref,
                       record_count
                FROM cp.lineage_edge
                WHERE lineage_link_id = ANY(%s::uuid[])
                ORDER BY lineage_link_id, input_slot, lineage_edge_id
                """,
                (link_ids,),
            )):
                edges_by_link[row.pop("lineage_link_id")].append(row)

        traces = {}
        for link_id in link_ids:
            traces[link_id] = rows_as_dicts(conn.execute(TRACE_SQL, {"link_id": link_id}))

        for row in runs:
            row["stages"] = stages_by_run.get(row["run_id"], [])
        for row in links:
            row["edges"] = edges_by_link.get(row["lineage_link_id"], [])

        tables = {}
        for table in dashboard_target_tables(conn, workflow_run_ids):
            tables[table] = rows_as_dicts(conn.execute(
                f"""
                SELECT row_id, payload, _ods_workflow_run_id,
                       _ods_lineage_link_id::text,
                       _ods_output_link_id::text,
                       CASE
                         WHEN EXISTS (
                           SELECT 1
                           FROM ods.target_visibility tv
                           WHERE tv.lineage_link_id = t._ods_output_link_id
                             AND tv.status = 'Y'
                         ) THEN 'Y'
                         ELSE 'N'
                       END AS _ods_active_flag
                FROM ods.{sql_identifier(table)} t
                WHERE _ods_workflow_run_id = ANY(%s)
                ORDER BY row_id
                """,
                (workflow_run_ids,),
            ))

        files = rows_as_dicts(conn.execute(
            """
            SELECT DISTINCT f.file_id::text, f.s3_raw_path, f.file_md5,
                   f.business_date::text, f.state, f.domain, f.dataset
            FROM cp.file_catalogue f
            WHERE f.file_id IN (
                SELECT DISTINCT r.file_id FROM cp.run_log r
                WHERE r.workflow_run_id = ANY(%s) AND r.file_id IS NOT NULL
                UNION
                SELECT DISTINCT e.source_file_id
                FROM cp.lineage_edge e
                JOIN cp.lineage_link l ON l.lineage_link_id = e.lineage_link_id
                JOIN cp.run_log r ON r.run_id = l.consumer_run_id
                WHERE r.workflow_run_id = ANY(%s)
                  AND e.source_file_id IS NOT NULL
            )
            ORDER BY domain, dataset, business_date, s3_raw_path
            """,
            (workflow_run_ids, workflow_run_ids),
        ))

        package_ids = sorted({
            row["workflow_package_version_id"]
            for row in runs
            if row.get("workflow_package_version_id")
        })
        workflow_packages = []
        if package_ids:
            workflow_packages = rows_as_dicts(conn.execute(
                """
                SELECT wpv.workflow_package_version_id::text,
                       wp.workflow_package_id::text,
                       wp.package_name,
                       wp.domain,
                       wp.description,
                       wpv.version,
                       wpv.status,
                       wpv.package_hash,
                       wpv.ol_hash,
                       wpv.canonical_package,
                       wpv.ol_json,
                       wpv.approved_by,
                       wpv.approved_at::text,
                       wpv.activated_at::text,
                       wpv.retired_at::text,
                       wpv.created_at::text
                FROM cp.workflow_package_version wpv
                JOIN cp.workflow_package wp
                  ON wp.workflow_package_id = wpv.workflow_package_id
                WHERE wpv.workflow_package_version_id = ANY(%s::uuid[])
                ORDER BY wp.package_name, wpv.version
                """,
                (package_ids,),
            ))

        package_diagnostics = build_package_diagnostics(conn, workflow_run_ids)
        audit_status = build_audit_status(conn, workflow_run_ids, package_diagnostics)
        artifacts_rows = build_artifact_catalogue(conn, workflow_run_ids, run_ids, link_ids, files, package_ids)

        business_dates = sorted({
            execution["business_date"]
            for execution in executions
            if execution.get("business_date")
        })
        return jsonify({
            "workflow_run_id": workflow_run_ids[0],
            "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
            "scenario": {
                "source": "live-postgres",
                "domain": domain or "all",
                "business_dates": business_dates,
            },
            "executions": executions,
            "runs": runs,
            "links": links,
            "files": files,
            "artifacts": artifacts_rows,
            "workflow_packages": workflow_packages,
            "package_diagnostics": package_diagnostics,
            "audit_status": audit_status,
            "tables": tables,
            "traces": traces,
        })


def build_artifact_catalogue(
    conn,
    workflow_run_ids: list[str],
    run_ids: list[str],
    link_ids: list[str],
    files: list[dict[str, Any]],
    package_ids: list[str],
) -> list[dict[str, Any]]:
    file_ids = [row["file_id"] for row in files]
    if not any([workflow_run_ids, run_ids, link_ids, file_ids, package_ids]):
        return []
    return rows_as_dicts(conn.execute(
        """
        SELECT *
        FROM cp.dashboard_artifact_catalogue(%s,%s,%s,%s,%s)
        """,
        (
            workflow_run_ids or None,
            run_ids or None,
            link_ids or None,
            file_ids or None,
            package_ids or None,
        ),
    ))


def build_audit_status(conn, workflow_run_ids: list[str],
                       package_diagnostics: list[dict[str, Any]]) -> dict[str, Any]:
    if not workflow_run_ids:
        return {
            "unbound_run_count": 0,
            "package_diagnostic_count": 0,
            "package_error_count": 0,
            "open_dlq_count": 0,
            "resolved_dlq_count": 0,
            "compaction_audit_count": 0,
            "active_visibility_count": 0,
        }
    run_ids = [
        row[0]
        for row in conn.execute(
            """
            SELECT run_id
            FROM cp.run_log
            WHERE workflow_run_id = ANY(%s)
            """,
            (workflow_run_ids,),
        )
    ]
    unbound_run_count = conn.execute(
        """
        SELECT count(*)
        FROM cp.run_log
        WHERE workflow_run_id = ANY(%s)
          AND workflow_package_version_id IS NULL
        """,
        (workflow_run_ids,),
    ).fetchone()[0]
    if run_ids:
        dlq_counts = conn.execute(
            """
            SELECT count(*) FILTER (WHERE status = 'open') AS open_count,
                   count(*) FILTER (WHERE status = 'resolved') AS resolved_count
            FROM cp.dlq
            WHERE run_id = ANY(%s::uuid[])
            """,
            (run_ids,),
        ).fetchone()
        active_visibility_count = conn.execute(
            """
            SELECT count(*)
            FROM ods.target_visibility
            WHERE producer_run_id = ANY(%s::uuid[])
              AND status = 'Y'
            """,
            (run_ids,),
        ).fetchone()[0]
        compaction_audit_count = conn.execute(
            """
            SELECT count(*)
            FROM cp.target_compaction_audit
            WHERE compaction_run_id = ANY(%s::uuid[])
            """,
            (run_ids,),
        ).fetchone()[0]
    else:
        dlq_counts = (0, 0)
        active_visibility_count = 0
        compaction_audit_count = 0
    return {
        "unbound_run_count": unbound_run_count,
        "package_diagnostic_count": len(package_diagnostics),
        "package_error_count": sum(1 for item in package_diagnostics if item.get("severity") == "error"),
        "open_dlq_count": dlq_counts[0] or 0,
        "resolved_dlq_count": dlq_counts[1] or 0,
        "compaction_audit_count": compaction_audit_count,
        "active_visibility_count": active_visibility_count,
    }


def build_package_diagnostics(conn, workflow_run_ids: list[str]) -> list[dict[str, Any]]:
    if not workflow_run_ids:
        return []
    diagnostics: list[dict[str, Any]] = []
    missing = rows_as_dicts(conn.execute(
        """
        SELECT workflow_run_id, count(*) AS run_count
        FROM cp.run_log
        WHERE workflow_run_id = ANY(%s)
          AND workflow_package_version_id IS NULL
        GROUP BY workflow_run_id
        ORDER BY workflow_run_id
        """,
        (workflow_run_ids,),
    ))
    for row in missing:
        diagnostics.append({
            "check_name": "workflow_run_missing_package_version",
            "severity": "error",
            "workflow_run_id": row["workflow_run_id"],
            "object_type": "run_log",
            "message": f"{row['run_count']} run(s) are not bound to a workflow package version",
        })

    multiple = rows_as_dicts(conn.execute(
        """
        SELECT workflow_run_id,
               count(DISTINCT workflow_package_version_id) AS package_version_count
        FROM cp.run_log
        WHERE workflow_run_id = ANY(%s)
          AND workflow_package_version_id IS NOT NULL
        GROUP BY workflow_run_id
        HAVING count(DISTINCT workflow_package_version_id) > 1
        ORDER BY workflow_run_id
        """,
        (workflow_run_ids,),
    ))
    for row in multiple:
        diagnostics.append({
            "check_name": "workflow_run_multiple_package_versions",
            "severity": "error",
            "workflow_run_id": row["workflow_run_id"],
            "object_type": "run_log",
            "message": f"Workflow run uses {row['package_version_count']} package versions",
        })

    drift = rows_as_dicts(conn.execute(
        """
        SELECT wp.package_name,
               wpv.workflow_package_version_id::text,
               wpv.version,
               wpv.package_hash,
               encode(digest(wpv.canonical_package::text, 'sha256'), 'hex') AS actual_package_hash,
               wpv.ol_hash,
               encode(digest(wpv.ol_json::text, 'sha256'), 'hex') AS actual_ol_hash
        FROM cp.workflow_package_version wpv
        JOIN cp.workflow_package wp
          ON wp.workflow_package_id = wpv.workflow_package_id
        WHERE wpv.workflow_package_version_id IN (
            SELECT DISTINCT workflow_package_version_id
            FROM cp.run_log
            WHERE workflow_run_id = ANY(%s)
              AND workflow_package_version_id IS NOT NULL
        )
          AND (
              wpv.package_hash IS DISTINCT FROM encode(digest(wpv.canonical_package::text, 'sha256'), 'hex')
              OR wpv.ol_hash IS DISTINCT FROM encode(digest(wpv.ol_json::text, 'sha256'), 'hex')
          )
        ORDER BY wp.package_name, wpv.version
        """,
        (workflow_run_ids,),
    ))
    for row in drift:
        diagnostics.append({
            "check_name": "workflow_package_hash_drift",
            "severity": "error",
            "workflow_package_version_id": row["workflow_package_version_id"],
            "object_type": "workflow_package_version",
            "message": f"{row['package_name']} {row['version']} hash no longer matches stored JSON",
            "details": {
                "stored_package_hash": row["package_hash"],
                "actual_package_hash": row["actual_package_hash"],
                "stored_ol_hash": row["ol_hash"],
                "actual_ol_hash": row["actual_ol_hash"],
            },
        })

    inactive = rows_as_dicts(conn.execute(
        """
        SELECT DISTINCT wp.package_name,
               wpv.workflow_package_version_id::text,
               wpv.version,
               wpv.status
        FROM cp.run_log r
        JOIN cp.workflow_package_version wpv
          ON wpv.workflow_package_version_id = r.workflow_package_version_id
        JOIN cp.workflow_package wp
          ON wp.workflow_package_id = wpv.workflow_package_id
        WHERE r.workflow_run_id = ANY(%s)
          AND wpv.status NOT IN ('active', 'retired')
        ORDER BY wp.package_name, wpv.version
        """,
        (workflow_run_ids,),
    ))
    for row in inactive:
        diagnostics.append({
            "check_name": "workflow_run_uses_inactive_package_version",
            "severity": "warning",
            "workflow_package_version_id": row["workflow_package_version_id"],
            "object_type": "workflow_package_version",
            "message": f"{row['package_name']} {row['version']} is {row['status']}, not active",
        })
    return diagnostics


def build_evidence_pack(schema: str, table: str, row_id: int, conn=None) -> dict[str, Any]:
    if schema != "ods":
        raise ValueError("only ods target tables are supported")
    if conn is not None:
        return _build_evidence_pack(conn, schema, table, row_id)
    with connect() as live_conn:
        return _build_evidence_pack(live_conn, schema, table, row_id)


def _build_evidence_pack(conn, schema: str, table: str, row_id: int) -> dict[str, Any]:
        target_row = conn.execute(
            f"""
            SELECT row_id, payload, _ods_workflow_run_id,
                   _ods_lineage_link_id::text,
                   _ods_output_link_id::text,
                   _ods_source_file_id::text
            FROM ods.{sql_identifier(table)}
            WHERE row_id = %s
            """,
            (row_id,),
        ).fetchone()
        if target_row is None:
            raise LookupError(f"target row not found: {schema}.{table} row_id={row_id}")

        row = dict(zip(
            [
                "row_id",
                "payload",
                "_ods_workflow_run_id",
                "_ods_lineage_link_id",
                "_ods_output_link_id",
                "_ods_source_file_id",
            ],
            target_row,
        ))
        output_link_id = row["_ods_output_link_id"] or row["_ods_lineage_link_id"]

        output_link = rows_as_dicts(conn.execute(
            """
            SELECT l.lineage_link_id::text AS output_link_id,
                   l.consumer_run_id::text,
                   r.workflow_run_id,
                   r.pipeline_type,
                   r.domain,
                   r.dataset,
                   r.business_date::text,
                   r.trigger_type,
                   r.status AS run_status,
                   r.workflow_package_version_id::text,
                   r.started_at::text,
                   r.finished_at::text,
                   l.edge_type,
                   l.sink_type,
                   l.target_ref,
                   l.transform_version,
                   l.record_count,
                   l.created_at::text
            FROM cp.lineage_link l
            JOIN cp.run_log r ON r.run_id = l.consumer_run_id
            WHERE l.lineage_link_id = %s
            """,
            (output_link_id,),
        ))

        inputs = rows_as_dicts(conn.execute(
            """
            SELECT e.lineage_edge_id::text AS input_edge_id,
                   e.upstream_run_id::text,
                   e.upstream_lineage_link_id::text AS upstream_output_link_id,
                   e.source_file_id::text,
                   e.input_slot,
                   e.edge_type,
                   e.source_ref,
                   e.record_count
            FROM cp.lineage_edge e
            WHERE e.lineage_link_id = %s
            ORDER BY e.input_slot, e.lineage_edge_id
            """,
            (output_link_id,),
        ))

        trace = rows_as_dicts(conn.execute(TRACE_SQL, {"link_id": output_link_id}))
        raw_file_ids = sorted({
            item["source_file_id"]
            for item in trace
            if item.get("source_file_id")
        } | {
            item["source_file_id"]
            for item in inputs
            if item.get("source_file_id")
        })
        source_files = []
        if raw_file_ids:
            source_files = rows_as_dicts(conn.execute(
                """
                SELECT file_id::text, s3_raw_path, file_md5, business_date::text,
                       state, domain, dataset
                FROM cp.file_catalogue
                WHERE file_id = ANY(%s::uuid[])
                ORDER BY s3_raw_path
                """,
                (raw_file_ids,),
            ))

        visibility = rows_as_dicts(conn.execute(
            """
            SELECT visibility_id, domain, dataset, business_date::text,
                   sink_type, target_name, status, replacement_scope,
                   replacement_key, lineage_link_id::text AS output_link_id,
                   superseded_by::text, workflow_run_id, activated_at::text,
                   deactivated_at::text, reason, created_at::text
            FROM ods.target_visibility
            WHERE lineage_link_id = %s
            ORDER BY visibility_id
            """,
            (output_link_id,),
        ))

        reconciliation = rows_as_dicts(conn.execute(
            """
            SELECT recon_id, run_id::text, check_type, source_count,
                   accounted_count, discrepancy, status,
                   metrics, created_at::text
            FROM cp.reconciliation_log
            WHERE run_id = (
                SELECT consumer_run_id FROM cp.lineage_link WHERE lineage_link_id = %s
            )
            ORDER BY created_at, recon_id
            """,
            (output_link_id,),
        ))

        workflow_package = None
        package_version_id = output_link[0].get("workflow_package_version_id") if output_link else None
        if package_version_id:
            package_rows = rows_as_dicts(conn.execute(
                """
                SELECT wpv.workflow_package_version_id::text,
                       wp.workflow_package_id::text,
                       wp.package_name,
                       wp.domain,
                       wp.description,
                       wpv.version,
                       wpv.status,
                       wpv.package_hash,
                       wpv.ol_hash,
                       wpv.canonical_package,
                       wpv.ol_json,
                       wpv.approved_by,
                       wpv.approved_at::text,
                       wpv.activated_at::text,
                       wpv.retired_at::text,
                       wpv.created_at::text
                FROM cp.workflow_package_version wpv
                JOIN cp.workflow_package wp
                  ON wp.workflow_package_id = wpv.workflow_package_id
                WHERE wpv.workflow_package_version_id = %s
                """,
                (package_version_id,),
            ))
            workflow_package = package_rows[0] if package_rows else None

        silver_source = None
        source_silver_output_link_id = (row["payload"] or {}).get("source_silver_output_link_id")
        if source_silver_output_link_id:
            silver_trace = rows_as_dicts(
                conn.execute(TRACE_SQL, {"link_id": source_silver_output_link_id})
            )
            silver_source = {
                "source_silver_output_link_id": source_silver_output_link_id,
                "raw_files": sorted({
                    item["raw_s3_path"]
                    for item in silver_trace
                    if item.get("raw_s3_path")
                }),
                "trace": silver_trace,
            }

        transformation_yamls = (workflow_package or {}).get("canonical_package", {}).get("transformation_yamls", {})
        transform_version = (output_link[0] or {}).get("transform_version") if output_link else None
        transformation_yaml = transformation_yamls.get(transform_version) if transform_version else None

        return jsonify({
            "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
            "target": {
                "schema": schema,
                "table": table,
                "row_id": row_id,
            },
            "target_row": row,
            "output_link": output_link[0] if output_link else None,
            "visibility": visibility,
            "direct_inputs": inputs,
            "source_files": source_files,
            "reconciliation": reconciliation,
            "workflow_package": workflow_package,
            "transformation_yaml": transformation_yaml,
            "transformation_yamls": transformation_yamls,
            "trace": trace,
            "silver_source": silver_source,
        })


def render_evidence_report_html(evidence: dict[str, Any]) -> str:
    target = evidence.get("target", {})
    row = evidence.get("target_row", {})
    payload = row.get("payload") or {}
    output = evidence.get("output_link") or {}
    package = evidence.get("workflow_package") or {}
    transformation_yaml = evidence.get("transformation_yaml") or ""
    files = evidence.get("source_files") or []
    visibility = evidence.get("visibility") or []
    recon = evidence.get("reconciliation") or []
    silver_source = evidence.get("silver_source") or {}
    title = f"ODS Audit Evidence - {target.get('schema')}.{target.get('table')} row {target.get('row_id')}"
    raw_rows = "".join(
        f"<tr><td>{html_text(item.get('s3_raw_path'))}</td><td>{html_text(item.get('file_md5'))}</td><td>{html_text(item.get('dataset'))}</td></tr>"
        for item in files
    ) or "<tr><td colspan='3'>No raw files found</td></tr>"
    visibility_rows = "".join(
        f"<tr><td>{html_text(item.get('status'))}</td><td>{html_text(item.get('replacement_scope'))}</td><td>{html_text(item.get('replacement_key'))}</td><td>{html_text(item.get('output_link_id'))}</td></tr>"
        for item in visibility
    ) or "<tr><td colspan='4'>No visibility rows found</td></tr>"
    recon_rows = "".join(
        f"<tr><td>{html_text(item.get('check_type'))}</td><td>{html_text(item.get('status'))}</td><td>{html_text(item.get('source_count'))}</td><td>{html_text(item.get('accounted_count'))}</td></tr>"
        for item in recon
    ) or "<tr><td colspan='4'>No reconciliation rows found</td></tr>"
    return f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>{html_text(title)}</title>
  <style>
    body {{ font-family: Arial, sans-serif; color: #17202a; margin: 32px; line-height: 1.4; }}
    h1 {{ font-size: 26px; margin: 0 0 8px; }}
    h2 {{ font-size: 17px; margin: 24px 0 8px; border-bottom: 1px solid #d8dee6; padding-bottom: 6px; }}
    .meta {{ color: #5d6b7a; margin-bottom: 20px; }}
    .grid {{ display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 14px; }}
    .card {{ border: 1px solid #d8dee6; border-radius: 8px; padding: 14px; }}
    .fact {{ display: flex; justify-content: space-between; gap: 12px; border-bottom: 1px solid #edf0f4; padding: 6px 0; }}
    .fact span {{ color: #5d6b7a; font-size: 12px; text-transform: uppercase; }}
    .fact strong {{ text-align: right; overflow-wrap: anywhere; }}
    table {{ width: 100%; border-collapse: collapse; margin-top: 8px; }}
    th, td {{ border: 1px solid #d8dee6; padding: 8px; text-align: left; vertical-align: top; }}
    th {{ background: #f5f7fa; }}
    pre {{ white-space: pre-wrap; overflow-wrap: anywhere; background: #f5f7fa; border: 1px solid #d8dee6; border-radius: 8px; padding: 12px; }}
    @media print {{ body {{ margin: 18mm; }} .grid {{ grid-template-columns: 1fr; }} }}
  </style>
</head>
<body>
  <h1>{html_text(title)}</h1>
  <div class="meta">Generated at {html_text(evidence.get('generated_at'))}</div>
  <div class="grid">
    <section class="card">
      <h2>Target Row</h2>
      <div class="fact"><span>Business Key</span><strong>{html_text(payload.get('business_date'))} / {html_text(payload.get('order_id') or payload.get('customer_id') or payload.get('transaction_id'))}</strong></div>
      <div class="fact"><span>Workflow Run</span><strong>{html_text(row.get('_ods_workflow_run_id'))}</strong></div>
      <div class="fact"><span>Output Link</span><strong>{html_text(row.get('_ods_output_link_id'))}</strong></div>
      <div class="fact"><span>Payload</span><strong></strong></div>
      <pre>{html_text(payload)}</pre>
    </section>
    <section class="card">
      <h2>Workflow Package</h2>
      <div class="fact"><span>Name</span><strong>{html_text(package.get('package_name'))}</strong></div>
      <div class="fact"><span>Version</span><strong>{html_text(package.get('version'))}</strong></div>
      <div class="fact"><span>Status</span><strong>{html_text(package.get('status'))}</strong></div>
      <div class="fact"><span>Package Hash</span><strong>{html_text(package.get('package_hash'))}</strong></div>
      <div class="fact"><span>OL Hash</span><strong>{html_text(package.get('ol_hash'))}</strong></div>
    </section>
  </div>
  <h2>Output Link</h2>
  <pre>{html_text(output)}</pre>
  <h2>Selected Transformation YAML</h2>
  <pre>{html_text(transformation_yaml or 'No transformation YAML found for this output transform_version')}</pre>
  <h2>Visibility</h2>
  <table><thead><tr><th>Status</th><th>Scope</th><th>Key</th><th>Output Link</th></tr></thead><tbody>{visibility_rows}</tbody></table>
  <h2>Source Files</h2>
  <table><thead><tr><th>Raw Path</th><th>MD5</th><th>Dataset</th></tr></thead><tbody>{raw_rows}</tbody></table>
  <h2>Exact Silver Source</h2>
  <pre>{html_text(silver_source or 'Not applicable')}</pre>
  <h2>Reconciliation</h2>
  <table><thead><tr><th>Check</th><th>Status</th><th>Source</th><th>Accounted</th></tr></thead><tbody>{recon_rows}</tbody></table>
  <h2>Canonical Package JSON</h2>
  <pre>{html_text(package.get('canonical_package'))}</pre>
  <h2>OL JSON</h2>
  <pre>{html_text(package.get('ol_json'))}</pre>
</body>
</html>"""


def build_evidence_export_bundle(evidence: dict[str, Any]) -> tuple[bytes, str]:
    target = evidence.get("target", {})
    table = safe_filename(str(target.get("table") or "target"))
    row_id = safe_filename(str(target.get("row_id") or "row"))
    generated_at = safe_filename(str(evidence.get("generated_at") or "generated"))
    base = f"ods-evidence-{table}-row-{row_id}-{generated_at}"
    report_html = render_evidence_report_html(evidence)
    evidence_json = json.dumps(evidence, indent=2, sort_keys=True).encode("utf-8")
    package = evidence.get("workflow_package") or {}
    manifest = {
        "export_type": "ods-audit-evidence-bundle",
        "generated_at": evidence.get("generated_at"),
        "target": target,
        "output_link_id": (evidence.get("output_link") or {}).get("output_link_id"),
        "workflow_run_id": (evidence.get("output_link") or {}).get("workflow_run_id"),
        "workflow_package_version_id": package.get("workflow_package_version_id"),
        "package_hash": package.get("package_hash"),
        "ol_hash": package.get("ol_hash"),
        "files": [
            "audit-manifest.json",
            "evidence.json",
            "evidence-report.html",
            "transformation.yml",
            "trace.csv",
            "source-files.csv",
            "direct-inputs.csv",
            "visibility.csv",
            "reconciliation.csv",
            "workflow-package/canonical-package.json",
            "workflow-package/ol.json",
        ],
    }
    manifest["evidence_sha256"] = hashlib.sha256(evidence_json).hexdigest()
    manifest_bytes = json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8")

    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, mode="w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("audit-manifest.json", manifest_bytes)
        archive.writestr("evidence.json", evidence_json)
        archive.writestr("evidence-report.html", report_html.encode("utf-8"))
        archive.writestr("transformation.yml", (evidence.get("transformation_yaml") or "").encode("utf-8"))
        archive.writestr("trace.csv", csv_bytes(evidence.get("trace") or []))
        archive.writestr("source-files.csv", csv_bytes(evidence.get("source_files") or []))
        archive.writestr("direct-inputs.csv", csv_bytes(evidence.get("direct_inputs") or []))
        archive.writestr("visibility.csv", csv_bytes(evidence.get("visibility") or []))
        archive.writestr("reconciliation.csv", csv_bytes(evidence.get("reconciliation") or []))
        archive.writestr(
            "workflow-package/canonical-package.json",
            json.dumps(package.get("canonical_package") or {}, indent=2, sort_keys=True).encode("utf-8"),
        )
        archive.writestr(
            "workflow-package/ol.json",
            json.dumps(package.get("ol_json") or {}, indent=2, sort_keys=True).encode("utf-8"),
        )
        for transform_version, yaml_text in sorted((evidence.get("transformation_yamls") or {}).items()):
            archive.writestr(
                f"workflow-package/transformations/{safe_filename(transform_version)}.yml",
                str(yaml_text).encode("utf-8"),
            )
    return buffer.getvalue(), f"{base}.zip"


def register_evidence_export_artifact(
    conn,
    evidence: dict[str, Any],
    bundle: bytes,
    filename: str,
    *,
    commit: bool = True,
) -> str:
    target = evidence.get("target", {})
    output_link = evidence.get("output_link") or {}
    workflow_package = evidence.get("workflow_package") or {}
    return artifacts.register(
        conn,
        artifact_type="evidence_bundle",
        artifact_role="auditor_export",
        domain=output_link.get("domain"),
        dataset=target.get("table") or output_link.get("dataset"),
        business_date=output_link.get("business_date"),
        uri=(
            f"evidence://{target.get('schema', 'ods')}."
            f"{target.get('table', 'target')}/row/{target.get('row_id')}/{filename}"
        ),
        content_hash=hashlib.sha256(bundle).hexdigest(),
        format="zip",
        workflow_run_id=output_link.get("workflow_run_id"),
        producer_run_id=output_link.get("consumer_run_id"),
        output_link_id=output_link.get("output_link_id"),
        workflow_package_version_id=workflow_package.get("workflow_package_version_id"),
        metadata={
            "filename": filename,
            "target": target,
            "bundle_bytes": len(bundle),
            "source_file_count": len(evidence.get("source_files") or []),
            "trace_row_count": len(evidence.get("trace") or []),
        },
        commit=commit,
    )


def csv_bytes(rows: list[dict[str, Any]]) -> bytes:
    buffer = io.StringIO(newline="")
    if not rows:
        return b""
    fieldnames = sorted({key for row in rows for key in row.keys()})
    writer = csv.DictWriter(buffer, fieldnames=fieldnames, extrasaction="ignore")
    writer.writeheader()
    for row in rows:
        writer.writerow({
            key: json.dumps(value, sort_keys=True) if isinstance(value, (dict, list)) else value
            for key, value in row.items()
        })
    return buffer.getvalue().encode("utf-8")


def safe_filename(value: str) -> str:
    safe = re.sub(r"[^A-Za-z0-9._-]+", "-", value).strip("-")
    return safe[:120] or "evidence"


class DashboardHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/api/health":
            self.send_json({"ok": True, "source": "live-postgres"})
            return
        if parsed.path == "/api/snapshot":
            query = urllib.parse.parse_qs(parsed.query)
            domain = (query.get("domain") or [None])[0] or None
            try:
                self.send_json(build_live_snapshot(domain))
            except Exception as exc:  # Surface useful setup errors in the UI.
                self.send_json({"error": str(exc)}, status=500)
            return
        if parsed.path == "/api/evidence":
            query = urllib.parse.parse_qs(parsed.query)
            schema = (query.get("schema") or ["ods"])[0]
            table = (query.get("table") or [""])[0]
            row_id_raw = (query.get("row_id") or [""])[0]
            try:
                if not table or not row_id_raw:
                    raise ValueError("table and row_id are required")
                self.send_json(build_evidence_pack(schema, table, int(row_id_raw)))
            except LookupError as exc:
                self.send_json({"error": str(exc)}, status=404)
            except Exception as exc:
                self.send_json({"error": str(exc)}, status=500)
            return
        if parsed.path == "/api/evidence-report":
            query = urllib.parse.parse_qs(parsed.query)
            schema = (query.get("schema") or ["ods"])[0]
            table = (query.get("table") or [""])[0]
            row_id_raw = (query.get("row_id") or [""])[0]
            try:
                if not table or not row_id_raw:
                    raise ValueError("table and row_id are required")
                html = render_evidence_report_html(build_evidence_pack(schema, table, int(row_id_raw)))
                self.send_html(html)
            except LookupError as exc:
                self.send_json({"error": str(exc)}, status=404)
            except Exception as exc:
                self.send_json({"error": str(exc)}, status=500)
            return
        if parsed.path == "/api/evidence-export":
            query = urllib.parse.parse_qs(parsed.query)
            schema = (query.get("schema") or ["ods"])[0]
            table = (query.get("table") or [""])[0]
            row_id_raw = (query.get("row_id") or [""])[0]
            try:
                if not table or not row_id_raw:
                    raise ValueError("table and row_id are required")
                with connect() as conn:
                    evidence = build_evidence_pack(schema, table, int(row_id_raw), conn=conn)
                    bundle, filename = build_evidence_export_bundle(evidence)
                    register_evidence_export_artifact(conn, evidence, bundle, filename)
                self.send_binary(
                    bundle,
                    content_type="application/zip",
                    filename=filename,
                )
            except LookupError as exc:
                self.send_json({"error": str(exc)}, status=404)
            except Exception as exc:
                self.send_json({"error": str(exc)}, status=500)
            return

        path = parsed.path
        if path.startswith("/docs/"):
            target = (REPO_ROOT / path.lstrip("/")).resolve()
            docs_root = (REPO_ROOT / "docs").resolve()
            if not str(target).startswith(str(docs_root)) or not target.is_file():
                self.send_error(404, "File not found")
                return
            content_type = mimetypes.guess_type(target.name)[0] or "text/plain"
            data = target.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return
        if path in ("", "/"):
            path = "/index.html"
        target = (ROOT / path.lstrip("/")).resolve()
        if not str(target).startswith(str(ROOT)) or not target.is_file():
            self.send_error(404, "File not found")
            return
        content_type = mimetypes.guess_type(target.name)[0] or "application/octet-stream"
        data = target.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def send_json(self, payload: dict[str, Any], status: int = 200) -> None:
        data = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def send_html(self, html: str, status: int = 200) -> None:
        data = html.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def send_binary(self, data: bytes, *, content_type: str,
                    filename: str | None = None, status: int = 200) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Cache-Control", "no-store")
        if filename:
            self.send_header("Content-Disposition", f'attachment; filename="{filename}"')
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def main() -> None:
    server = ThreadingHTTPServer((HOST, PORT), DashboardHandler)
    print(f"Live ODS dashboard: http://localhost:{PORT}/index.html")
    print("Data source: Postgres via control.db.connect()")
    server.serve_forever()


if __name__ == "__main__":
    main()
