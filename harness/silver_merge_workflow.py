"""Silver-backed incremental merge workflow.

Production-style pattern:

* Raw File A lands, is written to a silver/history table, then published to a
  current target table for one business date.
* Raw File B lands later, is also written to silver/history, then the current
  target business-date slice is rebuilt from active silver history.
* Target visibility is business-date/slice level, so old current target storage
  can be removed later.
* Row payloads carry source_silver_output_link_id so the current target row can
  be tied back to the exact silver output that supplied it.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import uuid
from typing import Any

from psycopg.types.json import Jsonb

from control import dlq, lineage, recon, runs, stages, visibility, workflow_packages
from control.db import connect


DOMAIN = "silver_merge"
SILVER_DATASET = "silver_incremental_order_merge"
TARGET_DATASET = "business_date_order_merge"
AGG_DATASET = "business_date_order_summary"
REFERENCE_DATASET = "customer_reference_silver"
ENRICHED_DATASET = "enriched_order_merge"
SILVER_TARGET = f"ods.{SILVER_DATASET}"
TARGET = f"ods.{TARGET_DATASET}"
AGG_TARGET = f"ods.{AGG_DATASET}"
REFERENCE_TARGET = f"ods.{REFERENCE_DATASET}"
ENRICHED_TARGET = f"ods.{ENRICHED_DATASET}"
BUSINESS_DATE = dt.date(2026, 6, 4)
SINK_TYPE = "postgres"
PACKAGE_NAME = "silver_backed_order_merge"
PACKAGE_VERSION = "1.0.0"

FILE_A_ROWS = [
    {"order_id": "M100", "customer_id": "C010", "amount": 112.40},
    {"order_id": "M101", "customer_id": "C011", "amount": 44.95},
    {"order_id": "M102", "customer_id": "C012", "amount": 198.10},
]

FILE_B_ROWS = [
    {"order_id": "M102", "customer_id": "C012", "amount": 208.10},
    {"order_id": "M103", "customer_id": "C010", "amount": 67.25},
    {"order_id": "M104", "customer_id": "C013", "amount": 91.80},
]


def content_md5(rows: list[dict[str, Any]]) -> str:
    blob = json.dumps(rows, sort_keys=True, separators=(",", ":"))
    return hashlib.md5(blob.encode("utf-8")).hexdigest()


def base_row(row: dict[str, Any], *, batch: str, received_at: str,
             business_date: dt.date = BUSINESS_DATE) -> dict[str, Any]:
    return {
        **row,
        "business_date": str(business_date),
        "batch": batch,
        "received_at": received_at,
    }


def raw_file(batch: str, rows: list[dict[str, Any]], received_at: str,
             business_date: dt.date = BUSINESS_DATE,
             dataset: str = SILVER_DATASET) -> dict[str, Any]:
    materialized = [
        base_row(row, batch=batch, received_at=received_at, business_date=business_date)
        for row in rows
    ]
    return {
        "domain": DOMAIN,
        "dataset": dataset,
        "business_date": business_date,
        "s3_raw_path": f"s3://raw/{DOMAIN}/{dataset}/{business_date}/file-{batch}.json",
        "file_md5": content_md5(materialized),
        "rows": materialized,
        "batch": batch,
        "received_at": received_at,
    }


def workflow_package() -> dict[str, Any]:
    return {
        "package_name": PACKAGE_NAME,
        "version": PACKAGE_VERSION,
        "domain": DOMAIN,
        "description": "Silver-backed business-date merge with current target rebuild and aggregate publication.",
        "datasets": {
            "silver": SILVER_DATASET,
            "detail_target": TARGET_DATASET,
            "aggregate_target": AGG_DATASET,
            "customer_reference": REFERENCE_DATASET,
            "enriched_target": ENRICHED_DATASET,
        },
        "business_key": ["business_date", "order_id"],
        "visibility_policy": {
            "silver": {"scope": "append_only", "supersede": False},
            "detail_target": {"scope": "slice", "replacement_key": "business_date"},
            "aggregate_target": {"scope": "slice", "replacement_key": "business_date"},
            "enriched_target": {"scope": "slice", "replacement_key": "business_date"},
        },
        "storage_policy": {
            "current_targets_can_be_rebuilt_or_compacted": True,
            "silver_retains_history": True,
        },
        "lineage_expectations": [
            "Current target rows carry source_silver_output_link_id for exact row-source proof",
            "Target output graph names all silver outputs used to rebuild the business-date slice",
            "Aggregate sink traces through detail_to_aggregate back to silver and raw files",
            "Reference enrichment traces through both current order output and customer reference silver",
            "Late corrections and tombstones rebuild the business-date slice from silver",
            "Schema evolution binds new runs to a new workflow package version without rewriting old runs",
            "DLQ replay rows resolve to the corrected silver output link",
            "Backfills keep target visibility independent per business date",
            "Failed publish attempts do not activate target visibility",
            "Compaction deletes inactive target storage only after silver/source anchors are retained",
        ],
        "rerun_policy": "Delete and rebuild the business-date target slice from silver; activate visibility only after successful publish.",
        "transformation_yamls": transformation_yamls(),
    }


def transformation_yamls() -> dict[str, str]:
    return {
        "silver-history-v1": f"""version: silver-history-v1
process: write_silver_history
purpose: Validate and append raw order rows into durable silver history.
input_schema:
  dataset: raw.{SILVER_DATASET}
  required_columns: [order_id, customer_id, amount, business_date, batch, received_at]
  types:
    order_id: string
    customer_id: string
    amount: decimal
    business_date: date
    batch: string
    received_at: timestamp
validation:
  required_not_null: [order_id, customer_id, business_date, received_at]
  amount_rule: amount must be numeric
transformations:
  - add business_date, batch, and received_at if supplied by file envelope
  - register file in cp.file_catalogue
  - write rows to {SILVER_TARGET}
  - stamp _ods_workflow_run_id, _ods_lineage_link_id, _ods_output_link_id, _ods_source_file_id
output_schema:
  dataset: {SILVER_TARGET}
  payload_columns: [order_id, customer_id, amount, business_date, batch, received_at, operation]
visibility:
  replacement_scope: append_only
  supersede: false
reconciliation:
  source_count: raw rows
  accounted_count: silver rows written
""",
        "validate-order-schema-v1": f"""version: validate-order-schema-v1
process: validate_order_schema
purpose: Split good order rows from invalid rows before silver write.
input_schema:
  dataset: raw.{SILVER_DATASET}
  required_columns: [order_id, customer_id, amount]
validation:
  order_id: required
  amount: required and must be greater than or equal to 0
valid_output:
  next_transform: silver-history-v1
invalid_output:
  table: cp.dlq
  reason: invalid order row
  resolution_fields: [resolved_by_run_id, resolved_by_output_link_id]
reconciliation:
  source_count: raw rows
  accounted_count: good rows plus quarantined rows
""",
        "business-date-merge-v1": f"""version: business-date-merge-v1
process: rebuild_business_date_target
purpose: Rebuild the current Postgres serving slice for one business date from silver history.
input_schema:
  dataset: {SILVER_TARGET}
  required_columns: [order_id, customer_id, amount, business_date, batch, received_at]
selection:
  scope: one business_date
  winner_rule: latest received_at per order_id
  tombstone_rule: exclude rows where operation is delete or tombstone, or is_deleted is true
merge:
  target: {TARGET}
  mode: delete_existing_business_date_then_insert_current_rows
  key: [business_date, order_id]
mapping:
  payload.order_id: silver.order_id
  payload.customer_id: silver.customer_id
  payload.amount: silver.amount
  payload.business_date: silver.business_date
  payload.received_at: silver.received_at
  payload.source_batch: silver.batch
  payload.source_silver_output_link_id: upstream_silver_output_link_id
  payload.source_file_id: upstream_source_file_id
  _ods_workflow_run_id: workflow_run_id
  _ods_lineage_link_id: output_link_id
  _ods_output_link_id: output_link_id
visibility:
  table: ods.target_visibility
  replacement_scope: slice
  replacement_key: business_date
  supersede: previous active slice for same business_date
reconciliation:
  source_count: current rows selected from silver
  accounted_count: target rows inserted
""",
        "business-date-order-summary-v1": f"""version: business-date-order-summary-v1
process: aggregate_business_date_orders
purpose: Aggregate current order target rows by customer for one business date.
input_schema:
  dataset: {TARGET}
  required_columns: [customer_id, amount, business_date]
group_by: [business_date, customer_id]
aggregations:
  order_count: count(order_id)
  total_amount: round(sum(amount), 2)
output_schema:
  dataset: memory://{DOMAIN}/{AGG_DATASET}/<business_date>/aggregate
  columns: [business_date, customer_id, order_count, total_amount]
reconciliation:
  source_count: current target rows
  accounted_count: rows included in aggregate
""",
        "business-date-order-summary-sink-v1": f"""version: business-date-order-summary-sink-v1
process: publish_business_date_order_summary
purpose: Publish customer-level aggregate rows into Postgres.
input_schema:
  dataset: memory://{DOMAIN}/{AGG_DATASET}/<business_date>/aggregate
  required_columns: [business_date, customer_id, order_count, total_amount]
merge:
  target: {AGG_TARGET}
  mode: delete_existing_business_date_then_insert_aggregate_rows
  key: [business_date, customer_id]
mapping:
  payload.business_date: aggregate.business_date
  payload.customer_id: aggregate.customer_id
  payload.order_count: aggregate.order_count
  payload.total_amount: aggregate.total_amount
  _ods_workflow_run_id: workflow_run_id
  _ods_lineage_link_id: output_link_id
  _ods_output_link_id: output_link_id
visibility:
  replacement_scope: slice
  replacement_key: business_date
reconciliation:
  source_count: aggregate rows
  accounted_count: Postgres rows inserted
""",
        "enriched-orders-v1": f"""version: enriched-orders-v1
process: enrich_orders_with_customer_reference
purpose: Join current order rows to customer reference silver before writing enriched Postgres target.
input_schema:
  orders:
    dataset: {TARGET}
    required_columns: [order_id, customer_id, amount, business_date]
  customer_reference:
    dataset: {REFERENCE_TARGET}
    required_columns: [customer_id, customer_name, segment]
join:
  type: left
  key: customer_id
  missing_reference_defaults:
    customer_name: UNKNOWN
    customer_segment: unknown
mapping:
  payload.*: order payload fields
  payload.customer_name: reference.customer_name
  payload.customer_segment: reference.segment
  payload.source_order_output_link_id: order output_link_id
  payload.source_reference_output_link_id: reference output_link_id
merge:
  target: {ENRICHED_TARGET}
  mode: delete_existing_business_date_then_insert_enriched_rows
visibility:
  replacement_scope: slice
  replacement_key: business_date
reconciliation:
  source_count: order rows
  accounted_count: enriched rows inserted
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
            {"id": "silver", "type": "table", "label": SILVER_TARGET},
            {"id": "detail", "type": "target", "label": TARGET},
            {"id": "aggregate", "type": "target", "label": AGG_TARGET},
            {"id": "visibility", "type": "control", "label": "business-date slice visibility"},
        ],
        "edges": [
            {"from": "file_a", "to": "silver", "edge_type": "raw_to_curated"},
            {"from": "file_b", "to": "silver", "edge_type": "raw_to_curated"},
            {"from": "silver", "to": "detail", "edge_type": "canonical_to_sink"},
            {"from": "detail", "to": "aggregate", "edge_type": "detail_to_aggregate"},
            {"from": "aggregate", "to": "visibility", "edge_type": "canonical_to_sink"},
        ],
    }


def register_workflow_package(conn, *, commit: bool) -> str:
    return register_workflow_package_version(
        conn,
        version=PACKAGE_VERSION,
        package_patch={},
        commit=commit,
    )


def active_or_register_workflow_package(conn, *, commit: bool) -> str:
    package_version_id = conn.execute(
        "SELECT cp.active_workflow_package_version(%s)",
        (PACKAGE_NAME,),
    ).fetchone()[0]
    if package_version_id is not None:
        return str(package_version_id)
    return register_workflow_package(conn, commit=commit)


def register_workflow_package_version(conn, *, version: str,
                                      package_patch: dict[str, Any] | None = None,
                                      status: str = "active",
                                      commit: bool) -> str:
    package = workflow_package()
    package["version"] = version
    for key, value in (package_patch or {}).items():
        package[key] = value
    return workflow_packages.upsert_version(
        conn,
        package_name=PACKAGE_NAME,
        domain=DOMAIN,
        version=version,
        canonical_package=package,
        ol_json=workflow_ol_json(),
        status=status,
        description="Silver-backed incremental order merge demo",
        approved_by="ods-demo",
        commit=commit,
    )


def ensure_tables(conn) -> None:
    for table in (SILVER_DATASET, TARGET_DATASET, AGG_DATASET, REFERENCE_DATASET, ENRICHED_DATASET):
        conn.execute(
            f"""
            CREATE TABLE IF NOT EXISTS ods.{table} (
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
        conn.execute(f"ALTER TABLE ods.{table} ADD COLUMN IF NOT EXISTS _ods_output_link_id UUID")
        conn.execute(
            f"ALTER TABLE ods.{table} ADD COLUMN IF NOT EXISTS _ods_source_file_id UUID "
            f"REFERENCES cp.file_catalogue(file_id)"
        )
        conn.execute(
            f"ALTER TABLE ods.{table} "
            f"DROP CONSTRAINT IF EXISTS ods_{table}_link_mirror_consistent"
        )
        conn.execute(
            f"ALTER TABLE ods.{table} "
            f"ADD CONSTRAINT ods_{table}_link_mirror_consistent CHECK ("
            f"_ods_output_link_id IS NULL OR _ods_lineage_link_id IS NULL "
            f"OR _ods_output_link_id = _ods_lineage_link_id)"
        )


def reset_state(conn) -> None:
    ensure_tables(conn)
    conn.execute(
        """
        DELETE FROM cp.target_compaction_audit
        WHERE domain = %s
           OR compaction_run_id IN (SELECT run_id FROM cp.run_log WHERE domain = %s)
        """,
        (DOMAIN, DOMAIN),
    )
    conn.execute(f"DELETE FROM ods.{AGG_DATASET}")
    conn.execute(f"DELETE FROM ods.{ENRICHED_DATASET}")
    conn.execute(f"DELETE FROM ods.{REFERENCE_DATASET}")
    conn.execute(f"DELETE FROM ods.{TARGET_DATASET}")
    conn.execute(f"DELETE FROM ods.{SILVER_DATASET}")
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


def write_silver(conn, *, file: dict[str, Any], workflow_run_id: str,
                 commit: bool) -> dict[str, Any]:
    dataset = file.get("dataset", SILVER_DATASET)
    target = f"ods.{dataset}"
    business_date = file["business_date"]
    file_id = runs.register_file(
        conn,
        s3_raw_path=file["s3_raw_path"],
        file_md5=file["file_md5"],
        business_date=business_date,
        domain=DOMAIN,
        dataset=dataset,
        commit=commit,
    )
    run_id = runs.start(
        conn,
        workflow_run_id=workflow_run_id,
        pipeline_type="canonicalization",
        domain=DOMAIN,
        dataset=dataset,
        business_date=business_date,
        trigger_type="manual",
        file_id=file_id,
        commit=commit,
    )
    with stages.stage_scope(conn, run_id, "write_silver_history", commit=commit) as stage:
        stage.record_in = len(file["rows"])
        stage.record_out = len(file["rows"])
        stage.metrics = {
            "raw_file": file["s3_raw_path"],
            "silver_table": target,
            "batch": file["batch"],
        }

    link_id = lineage.write_link_then_rows(
        conn,
        consumer_run_id=run_id,
        edge_type="raw_to_curated",
        target_ref={
            "path": f"postgres://{target}",
            "content_hash": f"silver-{dataset}-{file['file_md5']}",
            "version": 1,
        },
        record_count=len(file["rows"]),
        edges=[{
            "source_file_id": file_id,
            "edge_type": "raw_to_curated",
            "source_ref": {"path": file["s3_raw_path"], "batch": file["batch"]},
            "record_count": len(file["rows"]),
        }],
        rows=file["rows"],
        transform_version="silver-history-v1",
        source_file_id=file_id,
        commit=commit,
    )
    recon.reconcile_sink_link(conn, lineage_link_id=link_id, source_count=len(file["rows"]), commit=commit)
    runs.finalise(conn, run_id, status="succeeded", record_count_out=len(file["rows"]), commit=commit)

    visibility.activate(
        conn,
        domain=DOMAIN,
        dataset=dataset,
        business_date=business_date,
        sink_type="silver",
        target_name=target,
        file_id=file_id,
        output_link_id=link_id,
        producer_run_id=run_id,
        workflow_run_id=workflow_run_id,
        replacement_scope="append_only",
        replacement_key=file["batch"],
        reason=f"silver history {file['batch']}",
        supersede=False,
        commit=commit,
    )

    return {
        "file": file,
        "file_id": file_id,
        "run_id": run_id,
        "link_id": link_id,
        "rows": file["rows"],
        "record_count": len(file["rows"]),
    }


def current_rows_from_silver(silver_outputs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    by_order: dict[str, dict[str, Any]] = {}
    for output in silver_outputs:
        for row in output["rows"]:
            enriched = {
                **row,
                "source_silver_output_link_id": output["link_id"],
                "source_file_id": output["file_id"],
                "source_batch": output["file"]["batch"],
            }
            current = by_order.get(row["order_id"])
            if current is None or row["received_at"] > current["received_at"]:
                by_order[row["order_id"]] = enriched
    return [
        by_order[key]
        for key in sorted(by_order)
        if by_order[key].get("operation") not in {"delete", "tombstone"}
        and by_order[key].get("is_deleted") is not True
    ]


def rebuild_target_slice(conn, *, workflow_run_id: str, silver_outputs: list[dict[str, Any]],
                         label: str, commit: bool,
                         business_date: dt.date = BUSINESS_DATE) -> dict[str, Any]:
    current_rows = current_rows_from_silver(silver_outputs)
    run_id = runs.start(
        conn,
        workflow_run_id=workflow_run_id,
        pipeline_type="sink",
        domain=DOMAIN,
        dataset=TARGET_DATASET,
        business_date=business_date,
        trigger_type="manual",
        commit=commit,
    )
    with stages.stage_scope(conn, run_id, "rebuild_business_date_target", commit=commit) as stage:
        stage.record_in = sum(output["record_count"] for output in silver_outputs)
        stage.record_out = len(current_rows)
        stage.metrics = {
            "merge_mode": "delete_rebuild_business_date",
            "business_date": str(business_date),
            "silver_inputs": [output["link_id"] for output in silver_outputs],
        }

    # Current serving target only: remove the old business-date rows before
    # publishing the rebuilt slice. Silver remains the historical evidence.
    conn.execute(
        f"DELETE FROM ods.{TARGET_DATASET} WHERE payload->>'business_date' = %s",
        (str(business_date),),
    )

    link_id = lineage.write_link_then_rows(
        conn,
        consumer_run_id=run_id,
        edge_type="canonical_to_sink",
        target_ref={
            "path": f"postgres://{TARGET}",
            "content_hash": f"target-{TARGET_DATASET}-{workflow_run_id}",
            "version": 1,
        },
        record_count=len(current_rows),
        edges=[{
            "upstream_run_id": output["run_id"],
            "upstream_lineage_link_id": output["link_id"],
            "edge_type": "canonical_to_sink",
            "input_slot": slot,
            "source_ref": {
                "upstream_edge_type": "raw_to_curated",
                "silver_table": SILVER_TARGET,
                "batch": output["file"]["batch"],
            },
            "record_count": output["record_count"],
        } for slot, output in enumerate(silver_outputs)],
        rows=current_rows,
        sink_type=SINK_TYPE,
        transform_version="business-date-merge-v1",
        commit=commit,
    )
    recon.reconcile_sink_link(conn, lineage_link_id=link_id, source_count=len(current_rows), commit=commit)
    runs.finalise(conn, run_id, status="succeeded", record_count_out=len(current_rows), commit=commit)

    visibility_id = visibility.activate(
        conn,
        domain=DOMAIN,
        dataset=TARGET_DATASET,
        business_date=business_date,
        sink_type=SINK_TYPE,
        target_name=TARGET,
        file_id=None,
        output_link_id=link_id,
        producer_run_id=run_id,
        workflow_run_id=workflow_run_id,
        replacement_scope="slice",
        replacement_key=str(business_date),
        reason=label,
        supersede=True,
        commit=commit,
    )

    return {
        "run_id": run_id,
        "link_id": link_id,
        "visibility_id": visibility_id,
        "rows": current_rows,
        "record_count": len(current_rows),
    }


def aggregate_current_target(conn, *, workflow_run_id: str, target_output: dict[str, Any],
                             label: str, commit: bool,
                             business_date: dt.date = BUSINESS_DATE) -> dict[str, Any]:
    rows = rows_as_current_by_customer(target_output["rows"])
    aggregate_run_id = runs.start(
        conn,
        workflow_run_id=workflow_run_id,
        pipeline_type="aggregation",
        domain=DOMAIN,
        dataset=AGG_DATASET,
        business_date=business_date,
        trigger_type="manual",
        commit=commit,
    )
    with stages.stage_scope(conn, aggregate_run_id, "aggregate_business_date_orders", commit=commit) as stage:
        stage.record_in = target_output["record_count"]
        stage.record_out = len(rows)
        stage.metrics = {
            "aggregate_mode": "current_target_by_customer",
            "business_date": str(business_date),
            "detail_output_link_id": target_output["link_id"],
        }

    aggregate_link_id = lineage.write_link(
        conn,
        consumer_run_id=aggregate_run_id,
        edge_type="detail_to_aggregate",
        target_ref={
            "path": f"memory://{DOMAIN}/{AGG_DATASET}/{business_date}/aggregate",
            "content_hash": f"aggregate-canonical-{AGG_DATASET}-{workflow_run_id}",
            "version": 1,
        },
        record_count=len(rows),
        edges=[{
            "upstream_run_id": target_output["run_id"],
            "upstream_lineage_link_id": target_output["link_id"],
            "edge_type": "detail_to_aggregate",
            "input_slot": 0,
            "source_ref": {
                "detail_table": TARGET,
                "business_date": str(business_date),
            },
            "record_count": target_output["record_count"],
        }],
        transform_version="business-date-order-summary-v1",
        commit=commit,
    )
    recon.write_check(
        conn,
        run_id=aggregate_run_id,
        check_type="aggregate_business_date_orders",
        source_count=target_output["record_count"],
        accounted_count=target_output["record_count"],
        metrics={"aggregate_rows": len(rows), "aggregate_output_link_id": aggregate_link_id},
        commit=commit,
    )
    runs.finalise(conn, aggregate_run_id, status="succeeded", record_count_out=len(rows), commit=commit)

    sink_run_id = runs.start(
        conn,
        workflow_run_id=workflow_run_id,
        pipeline_type="sink",
        domain=DOMAIN,
        dataset=AGG_DATASET,
        business_date=business_date,
        trigger_type="manual",
        commit=commit,
    )
    with stages.stage_scope(conn, sink_run_id, "publish_business_date_order_summary", commit=commit) as stage:
        stage.record_in = len(rows)
        stage.record_out = len(rows)
        stage.metrics = {
            "aggregate_output_link_id": aggregate_link_id,
            "target": AGG_TARGET,
        }

    conn.execute(
        f"DELETE FROM ods.{AGG_DATASET} WHERE payload->>'business_date' = %s",
        (str(business_date),),
    )
    link_id = lineage.write_link_then_rows(
        conn,
        consumer_run_id=sink_run_id,
        edge_type="canonical_to_sink",
        target_ref={
            "path": f"postgres://{AGG_TARGET}",
            "content_hash": f"aggregate-sink-{AGG_DATASET}-{workflow_run_id}",
            "version": 1,
        },
        record_count=len(rows),
        edges=[{
            "upstream_run_id": aggregate_run_id,
            "upstream_lineage_link_id": aggregate_link_id,
            "edge_type": "canonical_to_sink",
            "input_slot": 0,
            "source_ref": {
                "upstream_edge_type": "detail_to_aggregate",
                "aggregate_dataset": AGG_DATASET,
            },
            "record_count": len(rows),
        }],
        rows=rows,
        sink_type=SINK_TYPE,
        transform_version="business-date-order-summary-sink-v1",
        commit=commit,
    )
    recon.reconcile_sink_link(conn, lineage_link_id=link_id, source_count=len(rows), commit=commit)
    runs.finalise(conn, sink_run_id, status="succeeded", record_count_out=len(rows), commit=commit)

    visibility_id = visibility.activate(
        conn,
        domain=DOMAIN,
        dataset=AGG_DATASET,
        business_date=business_date,
        sink_type=SINK_TYPE,
        target_name=AGG_TARGET,
        file_id=None,
        output_link_id=link_id,
        producer_run_id=sink_run_id,
        workflow_run_id=workflow_run_id,
        replacement_scope="slice",
        replacement_key=str(business_date),
        reason=label,
        supersede=True,
        commit=commit,
    )
    return {
        "run_id": sink_run_id,
        "aggregate_run_id": aggregate_run_id,
        "aggregate_link_id": aggregate_link_id,
        "link_id": link_id,
        "visibility_id": visibility_id,
        "rows": rows,
        "record_count": len(rows),
    }


def rows_as_current_by_customer(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    by_customer: dict[str, dict[str, Any]] = {}
    for row in rows:
        customer_id = row["customer_id"]
        bucket = by_customer.setdefault(customer_id, {
            "business_date": row["business_date"],
            "customer_id": customer_id,
            "order_count": 0,
            "total_amount": 0.0,
        })
        bucket["order_count"] += 1
        bucket["total_amount"] = round(bucket["total_amount"] + float(row["amount"]), 2)
    return [by_customer[key] for key in sorted(by_customer)]


def compact_inactive_target_storage(conn, *, workflow_run_id: str,
                                    silver_outputs: list[dict[str, Any]],
                                    commit: bool) -> dict[str, Any]:
    package_version_id = active_or_register_workflow_package(conn, commit=commit)
    run_id = runs.start(
        conn,
        workflow_run_id=workflow_run_id,
        pipeline_type="maintenance",
        domain=DOMAIN,
        dataset=TARGET_DATASET,
        business_date=BUSINESS_DATE,
        trigger_type="manual",
        commit=commit,
    )
    inactive_links = [
        row[0]
        for row in conn.execute(
            """
            SELECT lineage_link_id::text
            FROM ods.target_visibility
            WHERE domain = %s
              AND dataset = %s
              AND business_date = %s
              AND status = 'N'
            ORDER BY activated_at, visibility_id
            """,
            (DOMAIN, TARGET_DATASET, BUSINESS_DATE),
        )
    ]
    retained_anchor_links = [output["link_id"] for output in silver_outputs]
    audit_rows = []
    with stages.stage_scope(conn, run_id, "compact_inactive_target_storage", commit=commit) as stage:
        stage.record_in = len(inactive_links)
        for link_id in inactive_links:
            rows_deleted = conn.execute(
                f"""
                WITH deleted AS (
                    DELETE FROM ods.{TARGET_DATASET}
                    WHERE _ods_lineage_link_id = %s
                    RETURNING row_id
                )
                SELECT count(*) FROM deleted
                """,
                (link_id,),
            ).fetchone()[0]
            proof = {
                "target_table": TARGET,
                "silver_table": SILVER_TARGET,
                "retained_silver_output_links": retained_anchor_links,
                "reason": "inactive target output compacted; silver history retained",
            }
            audit_id = conn.execute(
                """
                INSERT INTO cp.target_compaction_audit (
                    compaction_run_id, domain, dataset, target_name,
                    business_date, inactive_output_link_id, rows_deleted,
                    retained_anchor_links, proof
                )
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                RETURNING compaction_audit_id
                """,
                [
                    run_id,
                    DOMAIN,
                    TARGET_DATASET,
                    TARGET,
                    BUSINESS_DATE,
                    link_id,
                    rows_deleted,
                    Jsonb(retained_anchor_links),
                    Jsonb(proof),
                ],
            ).fetchone()[0]
            audit_rows.append({
                "compaction_audit_id": audit_id,
                "inactive_output_link_id": link_id,
                "rows_deleted": rows_deleted,
                "retained_anchor_links": retained_anchor_links,
            })
        stage.record_out = sum(row["rows_deleted"] for row in audit_rows)
        stage.metrics = {
            "inactive_outputs": len(inactive_links),
            "rows_deleted": stage.record_out,
            "retained_anchor_links": retained_anchor_links,
        }
    runs.finalise(conn, run_id, status="succeeded", record_count_out=sum(row["rows_deleted"] for row in audit_rows), commit=commit)
    workflow_packages.bind_workflow_run(
        conn,
        workflow_run_id=workflow_run_id,
        package_version_id=package_version_id,
        commit=commit,
    )
    return {
        "workflow_run_id": workflow_run_id,
        "run_id": run_id,
        "workflow_package_version_id": package_version_id,
        "audit_rows": audit_rows,
        "rows_deleted": sum(row["rows_deleted"] for row in audit_rows),
    }


def enrich_current_orders(conn, *, workflow_run_id: str, target_output: dict[str, Any],
                          reference_output: dict[str, Any], commit: bool,
                          business_date: dt.date = BUSINESS_DATE) -> dict[str, Any]:
    ref_by_customer = {
        row["customer_id"]: row
        for row in reference_output["rows"]
    }
    rows = []
    for row in target_output["rows"]:
        ref = ref_by_customer.get(row["customer_id"], {})
        rows.append({
            **row,
            "customer_name": ref.get("customer_name", "UNKNOWN"),
            "customer_segment": ref.get("segment", "unknown"),
            "source_order_output_link_id": target_output["link_id"],
            "source_reference_output_link_id": reference_output["link_id"],
        })

    run_id = runs.start(
        conn,
        workflow_run_id=workflow_run_id,
        pipeline_type="sink",
        domain=DOMAIN,
        dataset=ENRICHED_DATASET,
        business_date=business_date,
        trigger_type="manual",
        commit=commit,
    )
    with stages.stage_scope(conn, run_id, "enrich_orders_with_customer_reference", commit=commit) as stage:
        stage.record_in = len(target_output["rows"])
        stage.record_out = len(rows)
        stage.metrics = {
            "order_output_link_id": target_output["link_id"],
            "reference_output_link_id": reference_output["link_id"],
        }
    conn.execute(
        f"DELETE FROM ods.{ENRICHED_DATASET} WHERE payload->>'business_date' = %s",
        (str(business_date),),
    )
    link_id = lineage.write_link_then_rows(
        conn,
        consumer_run_id=run_id,
        edge_type="canonical_to_sink",
        target_ref={
            "path": f"postgres://{ENRICHED_TARGET}",
            "content_hash": f"enriched-{ENRICHED_DATASET}-{workflow_run_id}",
            "version": 1,
        },
        record_count=len(rows),
        edges=[
            {
                "upstream_run_id": target_output["run_id"],
                "upstream_lineage_link_id": target_output["link_id"],
                "edge_type": "canonical_to_sink",
                "input_slot": 0,
                "source_ref": {"role": "orders"},
                "record_count": target_output["record_count"],
            },
            {
                "upstream_run_id": reference_output["run_id"],
                "upstream_lineage_link_id": reference_output["link_id"],
                "edge_type": "canonical_to_sink",
                "input_slot": 1,
                "source_ref": {"role": "customer_reference"},
                "record_count": reference_output["record_count"],
            },
        ],
        rows=rows,
        sink_type=SINK_TYPE,
        transform_version="enriched-orders-v1",
        commit=commit,
    )
    recon.reconcile_sink_link(conn, lineage_link_id=link_id, source_count=len(rows), commit=commit)
    runs.finalise(conn, run_id, status="succeeded", record_count_out=len(rows), commit=commit)
    visibility_id = visibility.activate(
        conn,
        domain=DOMAIN,
        dataset=ENRICHED_DATASET,
        business_date=business_date,
        sink_type=SINK_TYPE,
        target_name=ENRICHED_TARGET,
        file_id=None,
        output_link_id=link_id,
        producer_run_id=run_id,
        workflow_run_id=workflow_run_id,
        replacement_scope="slice",
        replacement_key=str(business_date),
        reason="enriched order target",
        supersede=True,
        commit=commit,
    )
    return {
        "run_id": run_id,
        "link_id": link_id,
        "visibility_id": visibility_id,
        "rows": rows,
        "record_count": len(rows),
    }


def write_silver_with_dlq(conn, *, file: dict[str, Any], workflow_run_id: str,
                          commit: bool) -> dict[str, Any]:
    good_rows = [
        row for row in file["rows"]
        if row.get("order_id") and float(row.get("amount", 0)) >= 0
    ]
    bad_rows = [row for row in file["rows"] if row not in good_rows]
    file_id = runs.register_file(
        conn,
        s3_raw_path=file["s3_raw_path"],
        file_md5=file["file_md5"],
        business_date=file["business_date"],
        domain=DOMAIN,
        dataset=file["dataset"],
        commit=commit,
    )
    run_id = runs.start(
        conn,
        workflow_run_id=workflow_run_id,
        pipeline_type="canonicalization",
        domain=DOMAIN,
        dataset=file["dataset"],
        business_date=file["business_date"],
        trigger_type="manual",
        file_id=file_id,
        commit=commit,
    )
    with stages.stage_scope(conn, run_id, "validate_order_schema", commit=commit) as stage:
        stage.record_in = len(file["rows"])
        stage.record_out = len(good_rows)
        stage.metrics = {"good": len(good_rows), "dlq": len(bad_rows)}
    dlq_ids = []
    for bad in bad_rows:
        dlq_ids.append(dlq.quarantine(
            conn,
            run_id=run_id,
            stage="validate_order_schema",
            reason="invalid order row",
            source_ref={"path": file["s3_raw_path"], "batch": file["batch"]},
            payload_ref=f"{file['s3_raw_path']}#{bad.get('order_id', 'missing')}",
            record_count=1,
            failed_payload=bad,
            source_file_id=file_id,
            commit=commit,
        ))
    runs.finalise(
        conn,
        run_id,
        status="succeeded" if good_rows else "failed",
        record_count_out=len(good_rows),
        commit=commit,
    )
    result = None
    if good_rows:
        good_file = {**file, "rows": good_rows, "file_md5": content_md5(good_rows)}
        result = write_silver(conn, file=good_file, workflow_run_id=workflow_run_id, commit=commit)
    return {
        "validation_run_id": run_id,
        "file_id": file_id,
        "dlq_ids": dlq_ids,
        "good": result,
        "bad_rows": bad_rows,
    }


def bind_schema_v2_workflow(conn, *, workflow_run_id: str, commit: bool) -> str:
    package_version_id = register_workflow_package_version(
        conn,
        version="2.0.0",
        package_patch={
            "schema_version": "orders.v2",
            "new_columns": ["currency"],
            "description": "Schema v2 adds order currency while preserving silver-backed merge lineage.",
        },
        commit=commit,
    )
    workflow_packages.bind_workflow_run(
        conn,
        workflow_run_id=workflow_run_id,
        package_version_id=package_version_id,
        commit=commit,
    )
    return package_version_id


def run_demo(conn, *, commit: bool = True) -> dict[str, Any]:
    ensure_tables(conn)
    package_version_id = register_workflow_package(conn, commit=commit)
    file_a = raw_file("A-0900", FILE_A_ROWS, "2026-06-04T09:00:00+01:00")
    file_b = raw_file("B-1130", FILE_B_ROWS, "2026-06-04T11:30:00+01:00")

    workflow_a = str(uuid.uuid4())
    silver_a = write_silver(conn, file=file_a, workflow_run_id=workflow_a, commit=commit)
    target_a = rebuild_target_slice(
        conn,
        workflow_run_id=workflow_a,
        silver_outputs=[silver_a],
        label="09:00 File A current business-date target",
        commit=commit,
    )

    workflow_b = str(uuid.uuid4())
    silver_b = write_silver(conn, file=file_b, workflow_run_id=workflow_b, commit=commit)
    target_b = rebuild_target_slice(
        conn,
        workflow_run_id=workflow_b,
        silver_outputs=[silver_a, silver_b],
        label="11:30 File B rebuilt current business-date target",
        commit=commit,
    )
    aggregate_b = aggregate_current_target(
        conn,
        workflow_run_id=workflow_b,
        target_output=target_b,
        label="11:30 current target aggregate by customer",
        commit=commit,
    )
    workflow_packages.bind_workflow_runs(
        conn,
        workflow_run_ids=[workflow_a, workflow_b],
        package_version_id=package_version_id,
        commit=commit,
    )

    return {
        "workflow_run_ids": [workflow_a, workflow_b],
        "workflow_package_version_id": package_version_id,
        "silver": [silver_a, silver_b],
        "target": [target_a, target_b],
        "aggregate": aggregate_b,
        "expected_current_rows": len(target_b["rows"]),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--no-reset", action="store_true")
    args = parser.parse_args()
    with connect() as conn:
        conn.autocommit = False
        if not args.no_reset:
            reset_state(conn)
        result = run_demo(conn, commit=True)
        conn.commit()
    print(json.dumps({
        "workflow_run_ids": result["workflow_run_ids"],
        "silver_table": SILVER_TARGET,
        "target": TARGET,
        "expected_current_rows": result["expected_current_rows"],
    }, indent=2))


if __name__ == "__main__":
    main()
