"""Developer skeleton: file -> canonical -> merge -> Postgres using ODS.

This is a deliberately small, runnable teaching example. It uses the same ODS
control wrappers as the real harness, but keeps the business logic in plain
Python so developers can see where each control-plane call belongs.

Full workflow reference:
    harness/customer_transaction_workflow.py

Run from repository root:
    python ./examples/file_to_postgres_merge/file_to_postgres_merge.py --reset-target
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import pathlib
import sys
import uuid
from typing import Any

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from control import lineage, recon, runs, stages, visibility
from control.db import connect


DOMAIN = "developer_example"
CUSTOMER_DATASET = "customer"
TRANSACTION_DATASET = "transaction"
MERGE_DATASET = "dev_customer_transaction_merge"
TARGET_TABLE = f"ods.{MERGE_DATASET}"
SINK_TYPE = "postgres"
BUSINESS_DATE = dt.date(2026, 5, 29)

EXAMPLE_ROOT = pathlib.Path(__file__).resolve().parent
CONFIG_DIR = EXAMPLE_ROOT / "config"


CUSTOMER_ROWS = [
    {"customer_id": "C001", "customer_name": "Ada Lovelace", "segment": "Premium"},
    {"customer_id": "C002", "customer_name": "Grace Hopper", "segment": "Standard"},
    {"customer_id": "C003", "customer_name": "Katherine Johnson", "segment": "Premium"},
]

TRANSACTION_ROWS = [
    {"transaction_id": "T100", "customer_id": "C001", "amount": 125.50},
    {"transaction_id": "T101", "customer_id": "C001", "amount": 74.50},
    {"transaction_id": "T102", "customer_id": "C002", "amount": 33.00},
    {"transaction_id": "T103", "customer_id": "C003", "amount": 210.00},
]


def stable_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def md5_rows(rows: list[dict[str, Any]]) -> str:
    return hashlib.md5(stable_json(rows).encode("utf-8")).hexdigest()


def load_contract(name: str) -> dict[str, str]:
    """Load a YAML contract as text.

    This skeleton avoids a PyYAML dependency. In a production loader you would
    parse the YAML and drive validation/transforms from it. Here, the file is the
    developer-facing contract and its hash becomes part of the output identity.
    """
    path = CONFIG_DIR / name
    text = path.read_text(encoding="utf-8")
    return {
        "name": name.removesuffix(".yml"),
        "path": str(path),
        "text": text,
        "hash": sha256_text(text),
    }


def ensure_target_table(conn) -> None:
    """Create the example target table expected by cp.write_link_then_rows.

    The SQL function inserts into ods.<run_log.dataset>, so the sink run below
    uses dataset='dev_customer_transaction_merge'.
    """
    conn.execute("CREATE SCHEMA IF NOT EXISTS ods")
    conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS ods.{MERGE_DATASET} (
            row_id BIGSERIAL PRIMARY KEY,
            payload JSONB NOT NULL,
            _ods_workflow_run_id TEXT,
            _ods_lineage_link_id UUID NOT NULL REFERENCES cp.lineage_link(lineage_link_id),
            _ods_source_file_id UUID,
            _ods_output_link_id UUID,
            CONSTRAINT {MERGE_DATASET}_output_link_mirror_chk
                CHECK (_ods_output_link_id IS NULL OR _ods_output_link_id = _ods_lineage_link_id)
        )
        """
    )
    conn.execute(
        f"""
        CREATE INDEX IF NOT EXISTS {MERGE_DATASET}_lineage_idx
            ON ods.{MERGE_DATASET} (_ods_lineage_link_id)
        """
    )
    conn.execute(
        f"""
        CREATE INDEX IF NOT EXISTS {MERGE_DATASET}_output_link_idx
            ON ods.{MERGE_DATASET} (_ods_output_link_id)
        """
    )


def reset_target_rows(conn) -> None:
    """Clear only the example target table rows.

    We leave control-plane audit history intact. Each run gets a fresh workflow id
    and can be inspected independently in the dashboard.
    """
    conn.execute(f"DELETE FROM ods.{MERGE_DATASET}")


def source_file(dataset: str, rows: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "dataset": dataset,
        "business_date": BUSINESS_DATE,
        "rows": rows,
        "path": f"s3://developer-example/raw/{dataset}/{BUSINESS_DATE}.json",
        "md5": md5_rows(rows),
    }


def register_and_ingest(conn, *, workflow_run_id: str, file: dict[str, Any]) -> dict[str, Any]:
    """Register a raw file and produce a curated output link.

    ODS functions executed through wrappers:
      - cp.register_file
      - cp.start_run
      - cp.start_stage / cp.finish_stage
      - cp.write_lineage_link
      - cp.patch_run
    """
    dataset = file["dataset"]
    file_id = runs.register_file(
        conn,
        s3_raw_path=file["path"],
        file_md5=file["md5"],
        business_date=file["business_date"],
        domain=DOMAIN,
        dataset=dataset,
        commit=False,
    )
    run_id = runs.start(
        conn,
        workflow_run_id=workflow_run_id,
        pipeline_type="ingest",
        domain=DOMAIN,
        dataset=dataset,
        business_date=file["business_date"],
        trigger_type="manual",
        file_id=file_id,
        commit=False,
    )
    with stages.stage_scope(conn, run_id, "read_raw_file", commit=False) as st:
        st.record_in = len(file["rows"])
        st.record_out = len(file["rows"])
        st.metrics = {"example": True, "raw_path": file["path"]}

    output_link_id = lineage.write_output_link(
        conn,
        consumer_run_id=run_id,
        edge_type="raw_to_curated",
        target_ref={
            "path": f"s3://developer-example/curated/{dataset}/{BUSINESS_DATE}.json",
            "content_hash": file["md5"],
            "version": 1,
        },
        record_count=len(file["rows"]),
        inputs=[{
            "source_file_id": file_id,
            "edge_type": "raw_to_curated",
            "input_slot": 0,
            "source_ref": {"slot_name": "raw", "path": file["path"], "format": "json"},
            "record_count": len(file["rows"]),
        }],
        transform_version="raw-json-ingest-v1",
        commit=False,
    )
    runs.finalise(conn, run_id, status="succeeded", record_count_out=len(file["rows"]), commit=False)
    return {"run_id": run_id, "file_id": file_id, "output_link_id": output_link_id, "rows": file["rows"]}


def canonicalize_customer(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [
        {
            "customer_id": row["customer_id"].strip(),
            "customer_name": row["customer_name"].strip(),
            "segment": row["segment"].strip().lower(),
        }
        for row in rows
    ]


def canonicalize_transaction(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [
        {
            "transaction_id": row["transaction_id"].strip(),
            "customer_id": row["customer_id"].strip(),
            "amount": float(row["amount"]),
        }
        for row in rows
    ]


def canonicalize(
    conn,
    *,
    workflow_run_id: str,
    dataset: str,
    upstream: dict[str, Any],
    contract: dict[str, str],
    transform,
) -> dict[str, Any]:
    """Create a canonical/silver output from a curated upstream output."""
    canonical_rows = transform(upstream["rows"])
    run_id = runs.start(
        conn,
        workflow_run_id=workflow_run_id,
        pipeline_type="canonicalize",
        domain=DOMAIN,
        dataset=dataset,
        business_date=BUSINESS_DATE,
        trigger_type="manual",
        commit=False,
    )
    with stages.stage_scope(conn, run_id, "apply_canonical_contract", commit=False) as st:
        st.record_in = len(upstream["rows"])
        st.record_out = len(canonical_rows)
        st.metrics = {"contract": contract["path"], "contract_hash": contract["hash"]}

    output_link_id = lineage.write_output_link(
        conn,
        consumer_run_id=run_id,
        edge_type="curated_to_canonical",
        target_ref={
            "path": f"s3://developer-example/canonical/{dataset}/{BUSINESS_DATE}.json",
            "content_hash": sha256_text(stable_json(canonical_rows) + contract["hash"]),
            "version": 1,
        },
        record_count=len(canonical_rows),
        inputs=[{
            "upstream_run_id": upstream["run_id"],
            "upstream_output_link_id": upstream["output_link_id"],
            "edge_type": "curated_to_canonical",
            "input_slot": 0,
            "source_ref": {"slot_name": dataset, "contract": contract["name"]},
            "record_count": len(upstream["rows"]),
        }],
        transform_version=f"{contract['name']}-v1",
        commit=False,
    )
    runs.finalise(conn, run_id, status="succeeded", record_count_out=len(canonical_rows), commit=False)
    return {"run_id": run_id, "output_link_id": output_link_id, "rows": canonical_rows}


def merge_customer_transaction(
    conn,
    *,
    workflow_run_id: str,
    customers: dict[str, Any],
    transactions: dict[str, Any],
    contract: dict[str, str],
) -> dict[str, Any]:
    """Merge two canonical outputs and record both as explicit input edges."""
    customer_by_id = {row["customer_id"]: row for row in customers["rows"]}
    merged_rows = []
    for tx in transactions["rows"]:
        customer = customer_by_id.get(tx["customer_id"])
        if customer is None:
            continue
        merged_rows.append({
            "business_date": str(BUSINESS_DATE),
            "transaction_id": tx["transaction_id"],
            "customer_id": tx["customer_id"],
            "customer_name": customer["customer_name"],
            "segment": customer["segment"],
            "amount": tx["amount"],
        })

    run_id = runs.start(
        conn,
        workflow_run_id=workflow_run_id,
        pipeline_type="merge",
        domain=DOMAIN,
        dataset=MERGE_DATASET,
        business_date=BUSINESS_DATE,
        trigger_type="manual",
        commit=False,
    )
    with stages.stage_scope(conn, run_id, "merge_customer_transaction", commit=False) as st:
        st.record_in = len(customers["rows"]) + len(transactions["rows"])
        st.record_out = len(merged_rows)
        st.metrics = {"contract": contract["path"], "join_key": "customer_id"}

    output_link_id = lineage.write_output_link(
        conn,
        consumer_run_id=run_id,
        edge_type="merge_to_canonical",
        target_ref={
            "path": f"s3://developer-example/canonical/{MERGE_DATASET}/{BUSINESS_DATE}.json",
            "content_hash": sha256_text(stable_json(merged_rows) + contract["hash"]),
            "version": 1,
        },
        record_count=len(merged_rows),
        inputs=[
            {
                "upstream_run_id": customers["run_id"],
                "upstream_output_link_id": customers["output_link_id"],
                "edge_type": "merge_to_canonical",
                "input_slot": 0,
                "source_ref": {"slot_name": "customer", "join_key": "customer_id"},
                "record_count": len(customers["rows"]),
            },
            {
                "upstream_run_id": transactions["run_id"],
                "upstream_output_link_id": transactions["output_link_id"],
                "edge_type": "merge_to_canonical",
                "input_slot": 1,
                "source_ref": {"slot_name": "transaction", "join_key": "customer_id"},
                "record_count": len(transactions["rows"]),
            },
        ],
        transform_version=f"{contract['name']}-v1",
        commit=False,
    )
    runs.finalise(conn, run_id, status="succeeded", record_count_out=len(merged_rows), commit=False)
    return {"run_id": run_id, "output_link_id": output_link_id, "rows": merged_rows}


def sink_to_postgres(
    conn,
    *,
    workflow_run_id: str,
    upstream: dict[str, Any],
    contract: dict[str, str],
) -> dict[str, Any]:
    """Write merged rows to Postgres through the sanctioned ODS sink function."""
    run_id = runs.start(
        conn,
        workflow_run_id=workflow_run_id,
        pipeline_type="sink",
        domain=DOMAIN,
        dataset=MERGE_DATASET,
        business_date=BUSINESS_DATE,
        trigger_type="manual",
        commit=False,
    )
    with stages.stage_scope(conn, run_id, "write_postgres_sink", commit=False) as st:
        st.record_in = len(upstream["rows"])
        st.record_out = len(upstream["rows"])
        st.metrics = {"target_table": TARGET_TABLE, "contract": contract["path"]}

    output_link_id = lineage.write_output_then_rows(
        conn,
        consumer_run_id=run_id,
        edge_type="canonical_to_sink",
        target_ref={
            "path": f"postgres://ods/{MERGE_DATASET}",
            "content_hash": sha256_text(stable_json(upstream["rows"]) + contract["hash"]),
            "version": 1,
        },
        record_count=len(upstream["rows"]),
        inputs=[{
            "upstream_run_id": upstream["run_id"],
            "upstream_output_link_id": upstream["output_link_id"],
            "edge_type": "canonical_to_sink",
            "input_slot": 0,
            "source_ref": {"slot_name": "merged_customer_transaction", "target_table": TARGET_TABLE},
            "record_count": len(upstream["rows"]),
        }],
        rows=upstream["rows"],
        sink_type=SINK_TYPE,
        transform_version=f"{contract['name']}-v1",
        commit=False,
    )
    recon.reconcile_sink_link(conn, lineage_link_id=output_link_id, source_count=len(upstream["rows"]), commit=False)
    runs.finalise(conn, run_id, status="succeeded", record_count_out=len(upstream["rows"]), commit=False)

    visibility_ids = []
    for row in upstream["rows"]:
        visibility_ids.append(
            visibility.activate(
                conn,
                domain=DOMAIN,
                dataset=MERGE_DATASET,
                business_date=BUSINESS_DATE,
                sink_type=SINK_TYPE,
                target_name=TARGET_TABLE,
                file_id=None,
                output_link_id=output_link_id,
                producer_run_id=run_id,
                workflow_run_id=workflow_run_id,
                replacement_scope="business_key",
                replacement_key=row["transaction_id"],
                reason="developer skeleton example",
                commit=False,
            )
        )

    return {"run_id": run_id, "output_link_id": output_link_id, "visibility_ids": visibility_ids}


def run_example(reset_target: bool) -> dict[str, Any]:
    workflow_run_id = f"dev-file-postgres-merge-{uuid.uuid4()}"
    contracts = {
        "customer": load_contract("customer_canonical.yml"),
        "transaction": load_contract("transaction_canonical.yml"),
        "merge": load_contract("customer_transaction_merge.yml"),
        "sink": load_contract("postgres_sink.yml"),
    }

    with connect() as conn:
        conn.autocommit = False
        try:
            ensure_target_table(conn)
            if reset_target:
                reset_target_rows(conn)

            customer_ingest = register_and_ingest(
                conn,
                workflow_run_id=workflow_run_id,
                file=source_file(CUSTOMER_DATASET, CUSTOMER_ROWS),
            )
            transaction_ingest = register_and_ingest(
                conn,
                workflow_run_id=workflow_run_id,
                file=source_file(TRANSACTION_DATASET, TRANSACTION_ROWS),
            )
            customer_canonical = canonicalize(
                conn,
                workflow_run_id=workflow_run_id,
                dataset=CUSTOMER_DATASET,
                upstream=customer_ingest,
                contract=contracts["customer"],
                transform=canonicalize_customer,
            )
            transaction_canonical = canonicalize(
                conn,
                workflow_run_id=workflow_run_id,
                dataset=TRANSACTION_DATASET,
                upstream=transaction_ingest,
                contract=contracts["transaction"],
                transform=canonicalize_transaction,
            )
            merged = merge_customer_transaction(
                conn,
                workflow_run_id=workflow_run_id,
                customers=customer_canonical,
                transactions=transaction_canonical,
                contract=contracts["merge"],
            )
            sink = sink_to_postgres(
                conn,
                workflow_run_id=workflow_run_id,
                upstream=merged,
                contract=contracts["sink"],
            )

            conn.commit()
        except Exception:
            conn.rollback()
            raise

    return {
        "workflow_run_id": workflow_run_id,
        "target_table": TARGET_TABLE,
        "row_count": len(merged["rows"]),
        "customer_ingest_run_id": customer_ingest["run_id"],
        "transaction_ingest_run_id": transaction_ingest["run_id"],
        "merge_run_id": merged["run_id"],
        "sink_run_id": sink["run_id"],
        "sink_output_link_id": sink["output_link_id"],
        "visibility_rows": len(sink["visibility_ids"]),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--reset-target",
        action="store_true",
        help="delete rows from ods.dev_customer_transaction_merge before writing the example",
    )
    args = parser.parse_args()
    result = run_example(reset_target=args.reset_target)
    print(json.dumps(result, indent=2, sort_keys=True))
    print()
    print("Trace rows with:")
    print(f"  SELECT * FROM {TARGET_TABLE} WHERE _ods_output_link_id = '{result['sink_output_link_id']}';")


if __name__ == "__main__":
    main()
