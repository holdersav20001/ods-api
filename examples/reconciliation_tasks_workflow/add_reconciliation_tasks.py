"""Add visible reconciliation task runs to an existing ODS workflow.

This is a presentation helper. It does not rewrite target data or lineage; it
turns existing cp.reconciliation_log checks into run/stage tasks so they are
visible in task-oriented dashboard views.

Example:
    python ./examples/reconciliation_tasks_workflow/add_reconciliation_tasks.py --workflow-id "24756d41-02ee-4bab-ba02-cef98920b783"
"""
from __future__ import annotations

import argparse
import pathlib
import re
import sys
from typing import Any


REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from control import lineage, recon, runs, stages
from control.db import connect


ORCHESTRATOR_TYPE = "presentation_reconciliation_task"


def safe_name(value: str | None) -> str:
    text = value or "check"
    return re.sub(r"[^A-Za-z0-9_]+", "_", text).strip("_") or "check"


def fetch_existing_presentation_tasks(conn, workflow_id: str) -> list[tuple[Any, ...]]:
    return conn.execute(
        """
        SELECT run_id::text, pipeline_type, dataset, status
        FROM cp.run_log
        WHERE workflow_run_id = %s
          AND orchestrator_type = %s
        ORDER BY started_at, pipeline_type, dataset
        """,
        [workflow_id, ORCHESTRATOR_TYPE],
    ).fetchall()


def fetch_source_reconciliation_rows(conn, workflow_id: str) -> list[dict[str, Any]]:
    cols = [
        "recon_id",
        "source_run_id",
        "workflow_run_id",
        "domain",
        "dataset",
        "business_date",
        "source_pipeline_type",
        "check_type",
        "source_count",
        "accounted_count",
        "discrepancy",
        "recon_status",
        "metrics",
    ]
    rows = conn.execute(
        """
        SELECT rl.recon_id,
               r.run_id::text AS source_run_id,
               r.workflow_run_id,
               r.domain,
               r.dataset,
               r.business_date,
               r.pipeline_type AS source_pipeline_type,
               rl.check_type,
               rl.source_count,
               rl.accounted_count,
               rl.discrepancy,
               rl.status AS recon_status,
               rl.metrics
        FROM cp.reconciliation_log rl
        JOIN cp.run_log r ON r.run_id = rl.run_id
        WHERE r.workflow_run_id = %s
          AND coalesce(r.orchestrator_type, '') <> %s
        ORDER BY rl.created_at, rl.recon_id
        """,
        [workflow_id, ORCHESTRATOR_TYPE],
    ).fetchall()
    return [dict(zip(cols, row)) for row in rows]


def ensure_reconciliation_edge_type(conn) -> None:
    """Register a presentation edge type that does not pollute data provenance."""
    conn.execute(
        """
        INSERT INTO cp.edge_type(edge_type, is_provenance)
        VALUES ('reconciliation_check', false)
        ON CONFLICT (edge_type) DO NOTHING
        """
    )


def source_output_link(conn, source_run_id: str) -> dict[str, Any] | None:
    """Return one output link produced by the source run, preferring sink links."""
    cols = ["output_link_id", "edge_type", "record_count", "target_ref"]
    row = conn.execute(
        """
        SELECT lineage_link_id::text AS output_link_id, edge_type, record_count, target_ref
        FROM cp.lineage_link
        WHERE consumer_run_id = %s
        ORDER BY
          CASE edge_type
            WHEN 'canonical_to_sink' THEN 0
            WHEN 'detail_to_aggregate' THEN 1
            WHEN 'merge_to_canonical' THEN 2
            WHEN 'curated_to_canonical' THEN 3
            WHEN 'raw_to_curated' THEN 4
            ELSE 9
          END,
          created_at DESC
        LIMIT 1
        """,
        [source_run_id],
    ).fetchone()
    return dict(zip(cols, row)) if row else None


def add_reconciliation_io_link(conn, *, run_id: str, row: dict[str, Any]) -> str | None:
    """Give the reconciliation task a visible input_edge and output_link.

    This is for presentation clarity. The edge type is non-provenance, so raw data
    lineage walks remain focused on actual data movement.
    """
    upstream = source_output_link(conn, row["source_run_id"])
    if not upstream:
        return None
    return lineage.write_output_link(
        conn,
        consumer_run_id=run_id,
        edge_type="reconciliation_check",
        target_ref={
            "path": f"reconciliation://{row['workflow_run_id']}/{run_id}",
            "content_hash": f"reconciliation-{row['recon_id']}-{row['source_run_id']}",
            "version": 1,
            "source_recon_id": row["recon_id"],
            "source_run_id": row["source_run_id"],
        },
        record_count=row["accounted_count"],
        inputs=[{
            "upstream_run_id": row["source_run_id"],
            "upstream_output_link_id": upstream["output_link_id"],
            "input_slot": 0,
            "edge_type": "reconciliation_check",
            "source_ref": {
                "source_check_type": row["check_type"],
                "source_recon_id": row["recon_id"],
                "source_output_edge_type": upstream["edge_type"],
            },
            "record_count": row["source_count"],
        }],
        transform_version="presentation-reconciliation-check-v1",
        commit=False,
    )


def add_reconciliation_task(conn, row: dict[str, Any]) -> str:
    """Create one run/stage pair for an existing reconciliation check."""
    check_type = safe_name(row["check_type"])
    pipeline_type = f"reconciliation_{check_type}"
    run_id = runs.start(
        conn,
        workflow_run_id=row["workflow_run_id"],
        pipeline_type=pipeline_type,
        domain=row["domain"],
        dataset=row["dataset"],
        business_date=row["business_date"],
        trigger_type="manual",
        orchestrator={
            "type": ORCHESTRATOR_TYPE,
            "task_id": pipeline_type,
            "payload": {
                "source_recon_id": row["recon_id"],
                "source_run_id": row["source_run_id"],
                "source_pipeline_type": row["source_pipeline_type"],
                "source_check_type": row["check_type"],
            },
        },
        commit=False,
    )
    with stages.stage_scope(conn, run_id, "reconciliation", commit=False) as st:
        st.record_in = row["source_count"]
        st.record_out = row["accounted_count"]
        st.metrics = {
            "presentation_task": True,
            "source_recon_id": row["recon_id"],
            "source_run_id": row["source_run_id"],
            "source_pipeline_type": row["source_pipeline_type"],
            "source_check_type": row["check_type"],
            "source_reconciliation_status": row["recon_status"],
            "source_discrepancy": row["discrepancy"],
            "source_metrics": row["metrics"] or {},
        }

    recon.write_check(
        conn,
        run_id=run_id,
        check_type=f"presentation_{row['check_type']}",
        source_count=row["source_count"],
        accounted_count=row["accounted_count"],
        metrics={
            "presentation_task": True,
            "copied_from_recon_id": row["recon_id"],
            "copied_from_run_id": row["source_run_id"],
            "copied_from_check_type": row["check_type"],
        },
        commit=False,
    )
    add_reconciliation_io_link(conn, run_id=run_id, row=row)
    runs.patch(
        conn,
        run_id,
        status="succeeded" if row["recon_status"] == "ok" else "failed",
        record_count_in=row["source_count"],
        record_count_out=row["accounted_count"],
        error=None if row["recon_status"] == "ok" else f"source reconciliation status: {row['recon_status']}",
        commit=False,
    )
    return run_id


def add_missing_reconciliation_io_links(conn, workflow_id: str) -> list[tuple[str, str | None]]:
    """Backfill input/output links for reconciliation tasks already created."""
    cols = [
        "run_id",
        "workflow_run_id",
        "domain",
        "dataset",
        "business_date",
        "source_run_id",
        "source_recon_id",
        "source_pipeline_type",
        "source_check_type",
        "source_count",
        "accounted_count",
    ]
    rows = conn.execute(
        """
        SELECT r.run_id::text,
               r.workflow_run_id,
               r.domain,
               r.dataset,
               r.business_date,
               r.orchestrator_payload #>> '{payload,source_run_id}' AS source_run_id,
               (r.orchestrator_payload #>> '{payload,source_recon_id}')::bigint AS source_recon_id,
               r.orchestrator_payload #>> '{payload,source_pipeline_type}' AS source_pipeline_type,
               r.orchestrator_payload #>> '{payload,source_check_type}' AS source_check_type,
               r.record_count_in AS source_count,
               r.record_count_out AS accounted_count
        FROM cp.run_log r
        WHERE r.workflow_run_id = %s
          AND r.orchestrator_type = %s
          AND NOT EXISTS (
            SELECT 1
            FROM cp.lineage_link l
            WHERE l.consumer_run_id = r.run_id
              AND l.edge_type = 'reconciliation_check'
          )
        ORDER BY r.started_at, r.pipeline_type, r.dataset
        """,
        [workflow_id, ORCHESTRATOR_TYPE],
    ).fetchall()
    created = []
    for raw in rows:
        item = dict(zip(cols, raw))
        link_id = add_reconciliation_io_link(
            conn,
            run_id=item["run_id"],
            row={
                "workflow_run_id": item["workflow_run_id"],
                "domain": item["domain"],
                "dataset": item["dataset"],
                "business_date": item["business_date"],
                "source_run_id": item["source_run_id"],
                "recon_id": item["source_recon_id"],
                "source_pipeline_type": item["source_pipeline_type"],
                "check_type": item["source_check_type"],
                "source_count": item["source_count"],
                "accounted_count": item["accounted_count"],
            },
        )
        created.append((item["run_id"], link_id))
    return created


def main() -> None:
    parser = argparse.ArgumentParser(description="Add presentation reconciliation task runs to a workflow.")
    parser.add_argument("--workflow-id", required=True, help="Existing workflow_run_id")
    parser.add_argument(
        "--allow-existing",
        action="store_true",
        help="allow adding tasks even if presentation reconciliation tasks already exist",
    )
    args = parser.parse_args()

    with connect() as conn:
        conn.autocommit = False
        ensure_reconciliation_edge_type(conn)
        existing = fetch_existing_presentation_tasks(conn, args.workflow_id)
        if existing and not args.allow_existing:
            created_links = add_missing_reconciliation_io_links(conn, args.workflow_id)
            conn.commit()
            print("Presentation reconciliation tasks already exist.")
            print(f"Added {len(created_links)} missing reconciliation input/output links.")
            for run_id, link_id in created_links:
                print(f"  run {run_id} -> link {link_id}")
            if not created_links:
                print("No changes made. Pass --allow-existing to add another set.")
            return

        source_rows = fetch_source_reconciliation_rows(conn, args.workflow_id)
        if not source_rows:
            raise SystemExit(f"No reconciliation rows found for workflow {args.workflow_id}")

        created = []
        try:
            for row in source_rows:
                created.append((row["check_type"], row["dataset"], add_reconciliation_task(conn, row)))
            conn.commit()
        except Exception:
            conn.rollback()
            raise

    print(f"created {len(created)} reconciliation presentation tasks")
    for check_type, dataset, run_id in created:
        print(f"  {check_type:32s} {dataset:32s} {run_id}")


if __name__ == "__main__":
    main()
