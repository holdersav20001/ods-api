"""Artefact catalogue helpers.

The catalogue is the audit inventory for every concrete thing the ODS creates
or depends on: raw files, produced outputs, Postgres targets, workflow packages,
and generated evidence bundles.
"""
from __future__ import annotations

from typing import Any

from psycopg.types.json import Jsonb


def infer_artifact_type(uri: str, explicit: str | None = None) -> str:
    if explicit:
        return explicit
    lower = uri.lower()
    if lower.startswith("postgres://"):
        return "postgres_table"
    if lower.startswith("package://"):
        return "workflow_package"
    if lower.startswith("evidence://"):
        return "evidence_bundle"
    if lower.startswith("report://"):
        return "report"
    if "/silver/" in lower or lower.startswith("s3://silver/"):
        return "silver_file"
    if lower.startswith("s3://raw/") or "/raw/" in lower:
        return "raw_file"
    if lower.endswith(".json") and ("/dlq/" in lower or "dlq" in lower):
        return "dlq_payload"
    return "other"


def infer_format(uri: str, explicit: str | None = None) -> str | None:
    if explicit:
        return explicit
    lower = uri.lower()
    if lower.startswith("postgres://"):
        return "postgres"
    for suffix, fmt in (
        (".zip", "zip"),
        (".json", "json"),
        (".yaml", "yaml"),
        (".yml", "yaml"),
        (".html", "html"),
        (".csv", "csv"),
        (".parquet", "parquet"),
    ):
        if lower.endswith(suffix):
            return fmt
    return None


def register(
    conn,
    *,
    uri: str,
    content_hash: str,
    artifact_type: str | None = None,
    artifact_role: str | None = None,
    domain: str | None = None,
    dataset: str | None = None,
    business_date: str | None = None,
    format: str | None = None,
    storage_state: str = "active",
    workflow_run_id: str | None = None,
    producer_run_id: str | None = None,
    output_link_id: str | None = None,
    source_file_id: str | None = None,
    workflow_package_version_id: str | None = None,
    metadata: dict[str, Any] | None = None,
    commit: bool = True,
) -> str:
    """Upsert one artefact through the sanctioned cp.register_artifact function."""
    artifact_id = conn.execute(
        """
        SELECT cp.register_artifact(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """,
        [
            infer_artifact_type(uri, artifact_type),
            artifact_role,
            domain,
            dataset,
            business_date,
            uri,
            content_hash,
            infer_format(uri, format),
            storage_state,
            workflow_run_id,
            producer_run_id,
            output_link_id,
            source_file_id,
            workflow_package_version_id,
            Jsonb(metadata or {}),
        ],
    ).fetchone()[0]
    if commit:
        conn.commit()
    return str(artifact_id)


def register_output_link(
    conn,
    *,
    output_link_id: str,
    producer_run_id: str,
    edge_type: str,
    target_ref: dict[str, Any],
    record_count: int,
    sink_type: str | None = None,
    transform_version: str | None = None,
    commit: bool = True,
) -> str:
    """Catalogue the artefact produced by an output link."""
    artifact_type = "postgres_table" if sink_type == "postgres" else infer_artifact_type(target_ref["path"])
    artifact_id = conn.execute(
        """
        SELECT cp.register_output_artifact(%s,%s,%s,%s,%s,%s,%s,%s)
        """,
        [
            output_link_id,
            artifact_type,
            edge_type,
            Jsonb(target_ref),
            record_count,
            sink_type,
            transform_version,
            Jsonb({
                "producer_run_id_argument": str(producer_run_id),
            }),
        ],
    ).fetchone()
    if commit:
        conn.commit()
    return str(artifact_id[0])


def backfill_existing(conn, *, commit: bool = True) -> int:
    """Populate the catalogue from already-existing control-plane records."""
    count = conn.execute("SELECT cp.backfill_artifact_catalogue()").fetchone()[0]
    if commit:
        conn.commit()
    return int(count)
