"""True incremental merge workflow demo.

This is intentionally different from the refeed demos:

* File A arrives at 09:00 and is merged into the target.
* File B arrives later and is merged into the same target.
* File B does not consume File A as data input.
* File B does not supersede File A as a whole.
* If File B contains the same business key, only that key is updated.
* Current rows trace to the file that supplied the current version.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import uuid
from typing import Any

from control import lineage, recon, runs, stages, visibility, workflow_packages
from control.db import connect


DOMAIN = "true_merge"
DATASET = "incremental_order_merge"
TARGET = f"ods.{DATASET}"
SINK_TYPE = "postgres"
BUSINESS_DATE = dt.date(2026, 6, 4)
PACKAGE_NAME = "true_incremental_order_merge"
PACKAGE_VERSION = "1.0.0"

FILE_A_ROWS = [
    {
        "order_id": "M100",
        "customer_id": "C010",
        "business_date": str(BUSINESS_DATE),
        "amount": 112.40,
        "batch": "A",
        "received_at": "2026-06-04T09:00:00+01:00",
    },
    {
        "order_id": "M101",
        "customer_id": "C011",
        "business_date": str(BUSINESS_DATE),
        "amount": 44.95,
        "batch": "A",
        "received_at": "2026-06-04T09:00:00+01:00",
    },
    {
        "order_id": "M102",
        "customer_id": "C012",
        "business_date": str(BUSINESS_DATE),
        "amount": 198.10,
        "batch": "A",
        "received_at": "2026-06-04T09:00:00+01:00",
    },
]

FILE_B_ROWS = [
    {
        "order_id": "M102",
        "customer_id": "C012",
        "business_date": str(BUSINESS_DATE),
        "amount": 208.10,
        "batch": "B",
        "received_at": "2026-06-04T11:30:00+01:00",
    },
    {
        "order_id": "M103",
        "customer_id": "C010",
        "business_date": str(BUSINESS_DATE),
        "amount": 67.25,
        "batch": "B",
        "received_at": "2026-06-04T11:30:00+01:00",
    },
    {
        "order_id": "M104",
        "customer_id": "C013",
        "business_date": str(BUSINESS_DATE),
        "amount": 91.80,
        "batch": "B",
        "received_at": "2026-06-04T11:30:00+01:00",
    },
]


def business_key(row: dict[str, Any]) -> str:
    return f"{row['business_date']}:{row['order_id']}"


def content_md5(rows: list[dict[str, Any]]) -> str:
    blob = json.dumps(rows, sort_keys=True, separators=(",", ":"))
    return hashlib.md5(blob.encode("utf-8")).hexdigest()


def ensure_target(conn) -> None:
    conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS ods.{DATASET} (
            row_id BIGSERIAL PRIMARY KEY,
            payload JSONB NOT NULL,
            _ods_workflow_run_id TEXT,
            _ods_lineage_link_id UUID NOT NULL
                REFERENCES cp.lineage_link(lineage_link_id),
            _ods_output_link_id UUID,
            _ods_source_file_id UUID
                REFERENCES cp.file_catalogue(file_id)
        )
        """
    )
    conn.execute(
        f"ALTER TABLE ods.{DATASET} "
        f"ADD COLUMN IF NOT EXISTS _ods_output_link_id UUID"
    )
    conn.execute(
        f"ALTER TABLE ods.{DATASET} "
        f"ADD COLUMN IF NOT EXISTS _ods_source_file_id UUID "
        f"REFERENCES cp.file_catalogue(file_id)"
    )
    conn.execute(
        f"ALTER TABLE ods.{DATASET} "
        f"DROP CONSTRAINT IF EXISTS ods_{DATASET}_link_mirror_consistent"
    )
    conn.execute(
        f"ALTER TABLE ods.{DATASET} "
        f"ADD CONSTRAINT ods_{DATASET}_link_mirror_consistent CHECK ("
        f"_ods_output_link_id IS NULL OR _ods_lineage_link_id IS NULL "
        f"OR _ods_output_link_id = _ods_lineage_link_id)"
    )


def reset_state(conn) -> None:
    ensure_target(conn)
    conn.execute(f"DELETE FROM ods.{DATASET}")
    conn.execute("DELETE FROM ods.target_visibility WHERE domain = %s", (DOMAIN,))

    domain_runs = "SELECT run_id FROM cp.run_log WHERE domain = %s"
    conn.execute(f"DELETE FROM cp.reconciliation_log WHERE run_id IN ({domain_runs})", (DOMAIN,))
    conn.execute(f"DELETE FROM cp.dlq WHERE run_id IN ({domain_runs})", (DOMAIN,))
    conn.execute(
        f"""
        DELETE FROM cp.lineage_edge
        WHERE lineage_link_id IN (
            SELECT lineage_link_id FROM cp.lineage_link
            WHERE consumer_run_id IN ({domain_runs})
        )
        """,
        (DOMAIN,),
    )
    conn.execute(f"DELETE FROM cp.lineage_link WHERE consumer_run_id IN ({domain_runs})", (DOMAIN,))
    conn.execute(f"DELETE FROM cp.run_stage_log WHERE run_id IN ({domain_runs})", (DOMAIN,))
    conn.execute("DELETE FROM cp.run_log WHERE domain = %s", (DOMAIN,))
    conn.execute("DELETE FROM cp.file_catalogue WHERE domain = %s", (DOMAIN,))


def raw_file(batch: str, rows: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "domain": DOMAIN,
        "dataset": DATASET,
        "business_date": BUSINESS_DATE,
        "s3_raw_path": f"s3://raw/{DOMAIN}/{DATASET}/{BUSINESS_DATE}/file-{batch}.json",
        "file_md5": content_md5(rows),
        "rows": rows,
        "batch": batch,
    }


def workflow_package() -> dict[str, Any]:
    return {
        "package_name": PACKAGE_NAME,
        "version": PACKAGE_VERSION,
        "domain": DOMAIN,
        "dataset": DATASET,
        "description": "True keyed merge: each file consumes only its own rows; target visibility changes by business key.",
        "business_key": ["business_date", "order_id"],
        "visibility_policy": {
            "scope": "business_key",
            "availability_status_changes": False,
            "supersedes_only_matching_keys": True,
        },
        "inputs": [
            {"name": "File A", "rows": ["M100", "M101", "M102"], "arrival": "09:00"},
            {"name": "File B", "rows": ["M102", "M103", "M104"], "arrival": "11:30"},
        ],
        "lineage_expectations": [
            "File B sink consumes only File B curated output",
            "Current M102 traces to File B",
            "Superseded M102 from File A remains in row history",
        ],
        "reconciliation": {"sink_link": "source row count equals target rows written per file"},
        "transformation_yamls": transformation_yamls(),
    }


def transformation_yamls() -> dict[str, str]:
    return {
        "receive-file-v1": f"""version: receive-file-v1
process: receive_file
purpose: Register one arrived raw file and produce a curated output for the same rows.
input_schema:
  dataset: raw.{DATASET}
  required_columns: [order_id, customer_id, business_date, amount, batch, received_at]
  types:
    order_id: string
    customer_id: string
    business_date: date
    amount: decimal
    batch: string
    received_at: timestamp
validation:
  required_not_null: [order_id, customer_id, business_date, amount]
  business_key: [business_date, order_id]
transformations:
  - register file in cp.file_catalogue using s3_raw_path and file_md5
  - copy raw row payloads unchanged into curated output
  - attach raw_to_curated lineage edge with source_file_id
output_schema:
  dataset: curated.{DATASET}
  columns: [order_id, customer_id, business_date, amount, batch, received_at]
reconciliation:
  source_count: raw rows
  accounted_count: curated rows
""",
        "true-merge-v1": f"""version: true-merge-v1
process: postgres_keyed_merge
purpose: Merge one curated file into the Postgres target by business key.
input_schema:
  dataset: curated.{DATASET}
  required_columns: [order_id, customer_id, business_date, amount, batch, received_at]
merge:
  target: {TARGET}
  key: [business_date, order_id]
  mode: insert_new_and_supersede_matching_key
  consumes_prior_target_as_data: false
mapping:
  payload.order_id: input.order_id
  payload.customer_id: input.customer_id
  payload.business_date: input.business_date
  payload.amount: input.amount
  payload.batch: input.batch
  payload.received_at: input.received_at
  _ods_workflow_run_id: workflow_run_id
  _ods_lineage_link_id: output_link_id
  _ods_output_link_id: output_link_id
  _ods_source_file_id: source_file_id
visibility:
  table: ods.target_visibility
  replacement_scope: business_key
  replacement_key: business_date || ':' || order_id
  supersede: only matching keys
reconciliation:
  source_count: curated rows for this file
  accounted_count: target rows written for this file
""",
    }


def workflow_ol_json() -> dict[str, Any]:
    return {
        "format": "ol",
        "version": "1.0",
        "workflow": PACKAGE_NAME,
        "nodes": [
            {"id": "file_a", "type": "raw_file", "label": "File A 09:00"},
            {"id": "file_b", "type": "raw_file", "label": "File B 11:30"},
            {"id": "curated_a", "type": "output", "label": "Curated A"},
            {"id": "curated_b", "type": "output", "label": "Curated B"},
            {"id": "target", "type": "target", "label": TARGET},
            {"id": "visibility", "type": "control", "label": "business-key visibility"},
        ],
        "edges": [
            {"from": "file_a", "to": "curated_a", "edge_type": "raw_to_curated"},
            {"from": "curated_a", "to": "target", "edge_type": "canonical_to_sink"},
            {"from": "file_b", "to": "curated_b", "edge_type": "raw_to_curated"},
            {"from": "curated_b", "to": "target", "edge_type": "canonical_to_sink"},
            {"from": "target", "to": "visibility", "edge_type": "activates"},
        ],
    }


def register_workflow_package(conn, *, commit: bool) -> str:
    return workflow_packages.upsert_version(
        conn,
        package_name=PACKAGE_NAME,
        domain=DOMAIN,
        version=PACKAGE_VERSION,
        canonical_package=workflow_package(),
        ol_json=workflow_ol_json(),
        status="active",
        description="True incremental order merge demo",
        approved_by="ods-demo",
        commit=commit,
    )


def ingest_file(conn, *, file: dict[str, Any], workflow_run_id: str,
                received_label: str, commit: bool) -> dict[str, str]:
    file_id = runs.register_file(
        conn,
        s3_raw_path=file["s3_raw_path"],
        file_md5=file["file_md5"],
        business_date=file["business_date"],
        domain=file["domain"],
        dataset=file["dataset"],
        commit=commit,
    )
    run_id = runs.start(
        conn,
        workflow_run_id=workflow_run_id,
        pipeline_type="ingestion",
        domain=DOMAIN,
        dataset=DATASET,
        business_date=BUSINESS_DATE,
        trigger_type="manual",
        file_id=file_id,
        commit=commit,
    )
    with stages.stage_scope(conn, run_id, "receive_file", commit=commit) as stage:
        stage.record_in = len(file["rows"])
        stage.record_out = len(file["rows"])
        stage.metrics = {
            "source_file": file["s3_raw_path"],
            "received": received_label,
        }
    link_id = lineage.write_link(
        conn,
        consumer_run_id=run_id,
        edge_type="raw_to_curated",
        target_ref={
            "path": f"s3://curated/{DOMAIN}/{DATASET}/{BUSINESS_DATE}/{file['batch']}.json",
            "content_hash": f"curated-{DATASET}-{file['file_md5']}",
            "version": 1,
        },
        record_count=len(file["rows"]),
        edges=[{
            "source_file_id": file_id,
            "edge_type": "raw_to_curated",
            "source_ref": {
                "path": file["s3_raw_path"],
                "batch": file["batch"],
            },
            "record_count": len(file["rows"]),
        }],
        transform_version="receive-file-v1",
        commit=commit,
    )
    recon.write_check(
        conn,
        run_id=run_id,
        check_type="receive_file",
        source_count=len(file["rows"]),
        accounted_count=len(file["rows"]),
        metrics={"output_link_id": link_id},
        commit=commit,
    )
    runs.finalise(conn, run_id, status="succeeded", record_count_out=len(file["rows"]), commit=commit)
    return {
        "run_id": run_id,
        "file_id": file_id,
        "link_id": link_id,
        "record_count": len(file["rows"]),
    }


def merge_file(conn, *, file: dict[str, Any], workflow_run_id: str,
               received_label: str, commit: bool) -> dict[str, str]:
    ingest = ingest_file(
        conn,
        file=file,
        workflow_run_id=workflow_run_id,
        received_label=received_label,
        commit=commit,
    )
    run_id = runs.start(
        conn,
        workflow_run_id=workflow_run_id,
        pipeline_type="sink",
        domain=DOMAIN,
        dataset=DATASET,
        business_date=BUSINESS_DATE,
        trigger_type="manual",
        commit=commit,
    )
    with stages.stage_scope(conn, run_id, "merge_file_into_target", commit=commit) as stage:
        stage.record_in = len(file["rows"])
        stage.record_out = len(file["rows"])
        stage.metrics = {
            "merge_mode": "keyed_upsert_true_merge",
            "source_file": file["s3_raw_path"],
            "received": received_label,
        }

    link_id = lineage.write_link_then_rows(
        conn,
        consumer_run_id=run_id,
        edge_type="canonical_to_sink",
        target_ref={
            "path": f"postgres://{TARGET}",
            "content_hash": f"postgres-{DATASET}-{file['file_md5']}",
            "version": 1,
        },
        record_count=len(file["rows"]),
        edges=[{
            "upstream_run_id": ingest["run_id"],
            "upstream_lineage_link_id": ingest["link_id"],
            "edge_type": "canonical_to_sink",
            "source_ref": {
                "upstream_edge_type": "raw_to_curated",
                "batch": file["batch"],
                "merge_mode": "keyed_upsert",
            },
            "record_count": len(file["rows"]),
        }],
        rows=file["rows"],
        sink_type=SINK_TYPE,
        transform_version="true-merge-v1",
        source_file_id=ingest["file_id"],
        commit=commit,
    )
    recon.reconcile_sink_link(
        conn, lineage_link_id=link_id, source_count=len(file["rows"]), commit=commit
    )
    runs.finalise(conn, run_id, status="succeeded", record_count_out=len(file["rows"]), commit=commit)

    visibility_ids = []
    for row in file["rows"]:
        visibility_ids.append(visibility.activate(
            conn,
            domain=DOMAIN,
            dataset=DATASET,
            business_date=BUSINESS_DATE,
            sink_type=SINK_TYPE,
            target_name=TARGET,
            file_id=ingest["file_id"],
            output_link_id=link_id,
            producer_run_id=run_id,
            workflow_run_id=workflow_run_id,
            replacement_scope="business_key",
            replacement_key=business_key(row),
            reason=f"{received_label} true merge",
            supersede=True,
            commit=commit,
        ))

    return {
        "workflow_run_id": workflow_run_id,
        "ingest_run_id": ingest["run_id"],
        "run_id": run_id,
        "file_id": ingest["file_id"],
        "curated_link_id": ingest["link_id"],
        "link_id": link_id,
        "visibility_ids": visibility_ids,
        "record_count": len(file["rows"]),
    }


def run_demo(conn, *, commit: bool = True) -> dict[str, Any]:
    ensure_target(conn)
    package_version_id = register_workflow_package(conn, commit=commit)
    file_a = raw_file("A-0900", FILE_A_ROWS)
    file_b = raw_file("B-1130", FILE_B_ROWS)
    result_a = merge_file(
        conn,
        file=file_a,
        workflow_run_id=str(uuid.uuid4()),
        received_label="09:00 File A",
        commit=commit,
    )
    result_b = merge_file(
        conn,
        file=file_b,
        workflow_run_id=str(uuid.uuid4()),
        received_label="11:30 File B",
        commit=commit,
    )
    workflow_packages.bind_workflow_runs(
        conn,
        workflow_run_ids=[result_a["workflow_run_id"], result_b["workflow_run_id"]],
        package_version_id=package_version_id,
        commit=commit,
    )
    return {
        "scenario": {
            "source": "live-postgres",
            "story": "True keyed merge: File A loads M100/M101/M102; File B updates M102 and adds M103/M104.",
            "business_dates": [str(BUSINESS_DATE)],
            "expected_active_rows": len({business_key(row) for row in FILE_A_ROWS + FILE_B_ROWS}),
        },
        "executions": [
            {
                "workflow_run_id": result_a["workflow_run_id"],
                "business_date": str(BUSINESS_DATE),
                "execution_type": "true_merge",
                "refeed_of_workflow_run_id": None,
                "description": "09:00 File A merged M100, M101, M102 into target",
            },
            {
                "workflow_run_id": result_b["workflow_run_id"],
                "business_date": str(BUSINESS_DATE),
                "execution_type": "true_merge",
                "refeed_of_workflow_run_id": None,
                "description": "11:30 File B updated M102 and added M103, M104",
            },
        ],
        "files": {"A": file_a, "B": file_b},
        "workflow_package_version_id": package_version_id,
        "A": result_a,
        "B": result_b,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--no-reset", action="store_true", help="Append a fresh demo run instead of resetting this demo domain.")
    args = parser.parse_args()
    with connect() as conn:
        conn.autocommit = False
        if not args.no_reset:
            reset_state(conn)
        result = run_demo(conn, commit=True)
        conn.commit()
    print(json.dumps({
        "workflow_run_ids": [item["workflow_run_id"] for item in result["executions"]],
        "target": TARGET,
        "expected_active_rows": result["scenario"]["expected_active_rows"],
    }, indent=2))


if __name__ == "__main__":
    main()
