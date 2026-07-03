"""Workflow package registry wrappers.

The canonical package is the auditable contract; OL JSON is a generated view of
that contract for diagrams/interchange.
"""
from __future__ import annotations

from typing import Any

from psycopg.types.json import Jsonb

def upsert_version(
    conn,
    *,
    package_name: str,
    domain: str,
    version: str,
    canonical_package: dict[str, Any],
    ol_json: dict[str, Any],
    status: str = "active",
    description: str | None = None,
    approved_by: str | None = "system",
    commit: bool = True,
) -> str:
    version_id = conn.execute(
        """
        SELECT cp.upsert_workflow_package_version(%s,%s,%s,%s,%s,%s,%s,%s)
        """,
        [
            package_name,
            domain,
            version,
            Jsonb(canonical_package),
            Jsonb(ol_json),
            status,
            description,
            approved_by,
        ],
    ).fetchone()[0]
    conn.execute("SELECT cp.register_workflow_package_artifact(%s)", [version_id])
    if commit:
        conn.commit()
    return str(version_id)


def bind_workflow_run(
    conn,
    *,
    workflow_run_id: str,
    package_version_id: str,
    commit: bool = True,
) -> int:
    count = conn.execute(
        "SELECT cp.bind_workflow_package_version(%s,%s)",
        [workflow_run_id, package_version_id],
    ).fetchone()[0]
    if commit:
        conn.commit()
    return int(count)


def bind_workflow_runs(
    conn,
    *,
    workflow_run_ids: list[str],
    package_version_id: str,
    commit: bool = True,
) -> int:
    count = 0
    for workflow_run_id in workflow_run_ids:
        count += bind_workflow_run(
            conn,
            workflow_run_id=workflow_run_id,
            package_version_id=package_version_id,
            commit=False,
        )
    if commit:
        conn.commit()
    return count
