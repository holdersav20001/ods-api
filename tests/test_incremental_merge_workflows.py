"""Presentation workflow scenarios for true merge and silver-backed merge.

These tests are deliberately business-facing: every scenario proves both the
current business view and the lineage path back to the file or silver output
that supplied the visible row.
"""
from __future__ import annotations

import uuid
import datetime as dt
import hashlib
import io
import json
import zipfile
from decimal import Decimal

import pytest

from control import dlq, runs, stages
from dashboard.server import (
    build_evidence_pack,
    build_evidence_export_bundle,
    build_package_diagnostics,
    register_evidence_export_artifact,
    render_evidence_report_html,
)
import harness.silver_merge_workflow as silver
import harness.true_merge_workflow as true_merge


def _raw_paths_for_target_row(conn, schema: str, table: str, row_id: int) -> set[str]:
    return {
        row[0]
        for row in conn.execute(
            f"SELECT raw_s3_path FROM cp.dashboard_target_row_trace(%s,%s,%s)",
            (schema, table, row_id),
        )
        if row[0] is not None
    }


def _raw_paths_for_output(conn, link_id) -> set[str]:
    return {
        row[0]
        for row in conn.execute(
            "SELECT raw_s3_path FROM cp.dashboard_output_trace(%s)",
            (link_id,),
        )
        if row[0] is not None
    }


def _true_merge_current_rows(conn) -> list[tuple[int, str, str, float, str]]:
    return list(conn.execute(
        f"""
        SELECT t.row_id,
               t.payload->>'order_id',
               t.payload->>'batch',
               (t.payload->>'amount')::numeric,
               v.status
        FROM ods.{true_merge.DATASET} t
        JOIN ods.target_visibility v
          ON v.lineage_link_id = t._ods_lineage_link_id
         AND v.replacement_key = (t.payload->>'business_date') || ':' || (t.payload->>'order_id')
        WHERE v.domain = %s
          AND v.dataset = %s
          AND v.status = 'Y'
        ORDER BY t.payload->>'order_id'
        """,
        (true_merge.DOMAIN, true_merge.DATASET),
    ))


def test_true_merge_current_rows_and_lineage_are_by_business_key(conn):
    true_merge.reset_state(conn)
    demo = true_merge.run_demo(conn, commit=False)

    physical_rows = conn.execute(
        f"SELECT count(*) FROM ods.{true_merge.DATASET}"
    ).fetchone()[0]
    assert physical_rows == 6

    current = _true_merge_current_rows(conn)
    assert [(order, batch) for _, order, batch, _, _ in current] == [
        ("M100", "A"),
        ("M101", "A"),
        ("M102", "B"),
        ("M103", "B"),
        ("M104", "B"),
    ]

    m102_versions = list(conn.execute(
        f"""
        SELECT t.payload->>'batch', v.status
        FROM ods.{true_merge.DATASET} t
        JOIN ods.target_visibility v
          ON v.lineage_link_id = t._ods_lineage_link_id
         AND v.replacement_key = (t.payload->>'business_date') || ':' || (t.payload->>'order_id')
        WHERE t.payload->>'order_id' = 'M102'
        ORDER BY t.payload->>'received_at'
        """
    ))
    assert m102_versions == [("A", "N"), ("B", "Y")]

    expected_path_by_batch = {
        "A": demo["files"]["A"]["s3_raw_path"],
        "B": demo["files"]["B"]["s3_raw_path"],
    }
    for row_id, order_id, batch, _, _ in current:
        raw_paths = _raw_paths_for_target_row(conn, "ods", true_merge.DATASET, row_id)
        assert raw_paths == {expected_path_by_batch[batch]}, (
            f"{order_id} should trace to the file that supplied its current version"
        )


def test_true_merge_file_b_consumes_only_file_b_not_file_a(conn):
    true_merge.reset_state(conn)
    demo = true_merge.run_demo(conn, commit=False)

    upstream_links = list(conn.execute(
        """
        SELECT e.upstream_lineage_link_id
        FROM cp.lineage_edge e
        WHERE e.lineage_link_id = %s
        """,
        (demo["B"]["link_id"],),
    ))
    assert upstream_links == [(uuid.UUID(demo["B"]["curated_link_id"]),)]

    raw_paths = _raw_paths_for_output(conn, demo["B"]["link_id"])
    assert raw_paths == {demo["files"]["B"]["s3_raw_path"]}


def test_silver_merge_rebuilds_current_target_but_keeps_silver_history(conn):
    silver.reset_state(conn)
    demo = silver.run_demo(conn, commit=False)

    silver_rows = conn.execute(
        f"SELECT count(*) FROM ods.{silver.SILVER_DATASET}"
    ).fetchone()[0]
    assert silver_rows == 6

    target_rows = list(conn.execute(
        f"""
        SELECT row_id,
               payload->>'order_id',
               payload->>'source_batch',
               payload->>'source_silver_output_link_id'
        FROM ods.{silver.TARGET_DATASET}
        ORDER BY payload->>'order_id'
        """
    ))
    assert [(order, batch) for _, order, batch, _ in target_rows] == [
        ("M100", "A-0900"),
        ("M101", "A-0900"),
        ("M102", "B-1130"),
        ("M103", "B-1130"),
        ("M104", "B-1130"),
    ]

    old_target_rows = conn.execute(
        f"SELECT count(*) FROM ods.{silver.TARGET_DATASET} WHERE _ods_lineage_link_id = %s",
        (demo["target"][0]["link_id"],),
    ).fetchone()[0]
    assert old_target_rows == 0

    visibility = {
        row[0]: row[1]
        for row in conn.execute(
        """
        SELECT lineage_link_id, status
        FROM ods.target_visibility
        WHERE domain = %s
          AND dataset = %s
          AND replacement_scope = 'slice'
        """,
        (silver.DOMAIN, silver.TARGET_DATASET),
        )
    }
    assert visibility == {
        uuid.UUID(demo["target"][0]["link_id"]): "N",
        uuid.UUID(demo["target"][1]["link_id"]): "Y",
    }

    path_by_silver_link = {
        str(output["link_id"]): output["file"]["s3_raw_path"]
        for output in demo["silver"]
    }
    for row_id, order_id, source_batch, source_link in target_rows:
        exact_raw_paths = _raw_paths_for_output(conn, source_link)
        assert exact_raw_paths == {path_by_silver_link[source_link]}, (
            f"{order_id} should trace via its source silver output"
        )

        target_graph_paths = _raw_paths_for_target_row(conn, "ods", silver.TARGET_DATASET, row_id)
        assert path_by_silver_link[source_link] in target_graph_paths
        assert source_batch in {"A-0900", "B-1130"}


def test_silver_merge_failed_after_silver_does_not_change_current_target(conn):
    silver.reset_state(conn)

    file_a = silver.raw_file("A-0900", silver.FILE_A_ROWS, "2026-06-04T09:00:00+01:00")
    workflow_a = str(uuid.uuid4())
    silver_a = silver.write_silver(conn, file=file_a, workflow_run_id=workflow_a, commit=False)
    target_a = silver.rebuild_target_slice(
        conn,
        workflow_run_id=workflow_a,
        silver_outputs=[silver_a],
        label="09:00 File A current business-date target",
        commit=False,
    )

    file_b = silver.raw_file("B-1130", silver.FILE_B_ROWS, "2026-06-04T11:30:00+01:00")
    silver_b = silver.write_silver(
        conn,
        file=file_b,
        workflow_run_id=str(uuid.uuid4()),
        commit=False,
    )

    active_target_links = list(conn.execute(
        """
        SELECT lineage_link_id
        FROM ods.target_visibility
        WHERE domain = %s
          AND dataset = %s
          AND status = 'Y'
        """,
        (silver.DOMAIN, silver.TARGET_DATASET),
    ))
    assert active_target_links == [(uuid.UUID(target_a["link_id"]),)]

    current_target = list(conn.execute(
        f"""
        SELECT payload->>'order_id', payload->>'source_batch'
        FROM ods.{silver.TARGET_DATASET}
        ORDER BY payload->>'order_id'
        """
    ))
    assert current_target == [("M100", "A-0900"), ("M101", "A-0900"), ("M102", "A-0900")]

    assert _raw_paths_for_output(conn, silver_b["link_id"]) == {file_b["s3_raw_path"]}


def test_silver_write_is_idempotent_for_same_file_and_workflow(conn):
    silver.reset_state(conn)

    file_a = silver.raw_file("A-0900", silver.FILE_A_ROWS, "2026-06-04T09:00:00+01:00")
    workflow_id = str(uuid.uuid4())
    first = silver.write_silver(conn, file=file_a, workflow_run_id=workflow_id, commit=False)
    second = silver.write_silver(conn, file=file_a, workflow_run_id=workflow_id, commit=False)

    assert second["file_id"] == first["file_id"]
    assert second["run_id"] == first["run_id"]
    assert second["link_id"] == first["link_id"]

    rows = conn.execute(
        f"SELECT count(*) FROM ods.{silver.SILVER_DATASET}"
    ).fetchone()[0]
    assert rows == 3

    active_visibility = list(conn.execute(
        """
        SELECT lineage_link_id, status
        FROM ods.target_visibility
        WHERE domain = %s
          AND dataset = %s
        """,
        (silver.DOMAIN, silver.SILVER_DATASET),
    ))
    assert active_visibility == [(uuid.UUID(first["link_id"]), "Y")]
    assert _raw_paths_for_output(conn, first["link_id"]) == {file_a["s3_raw_path"]}


def test_auditor_evidence_pack_for_silver_target_row(conn):
    silver.reset_state(conn)
    demo = silver.run_demo(conn, commit=False)

    m102 = conn.execute(
        f"""
        SELECT row_id
        FROM ods.{silver.TARGET_DATASET}
        WHERE payload->>'order_id' = 'M102'
        """
    ).fetchone()[0]

    evidence = build_evidence_pack("ods", silver.TARGET_DATASET, m102, conn=conn)

    assert evidence["target"] == {
        "schema": "ods",
        "table": silver.TARGET_DATASET,
        "row_id": m102,
    }
    assert evidence["target_row"]["payload"]["order_id"] == "M102"
    assert evidence["target_row"]["payload"]["source_batch"] == "B-1130"
    assert evidence["visibility"][0]["status"] == "Y"
    assert evidence["output_link"]["output_link_id"] == demo["target"][1]["link_id"]
    assert evidence["workflow_package"]["package_name"] == silver.PACKAGE_NAME
    assert evidence["workflow_package"]["version"] == silver.PACKAGE_VERSION
    assert evidence["workflow_package"]["package_hash"]
    assert evidence["workflow_package"]["ol_json"]["format"] == "ol"
    assert "business-date-merge-v1" in evidence["transformation_yaml"]
    assert "target: ods.business_date_order_merge" in evidence["transformation_yaml"]
    assert "silver-history-v1" in evidence["transformation_yamls"]
    assert evidence["silver_source"]["source_silver_output_link_id"] == demo["silver"][1]["link_id"]
    assert evidence["silver_source"]["raw_files"] == [demo["silver"][1]["file"]["s3_raw_path"]]
    assert {item["status"] for item in evidence["reconciliation"]} == {"ok"}

    report = render_evidence_report_html(evidence)
    assert "ODS Audit Evidence" in report
    assert "silver_backed_order_merge" in report
    assert "M102" in report
    assert demo["silver"][1]["file"]["s3_raw_path"] in report


def test_auditor_evidence_export_bundle_contains_archive_files(conn):
    silver.reset_state(conn)
    demo = silver.run_demo(conn, commit=False)

    m102 = conn.execute(
        f"""
        SELECT row_id
        FROM ods.{silver.TARGET_DATASET}
        WHERE payload->>'order_id' = 'M102'
        """
    ).fetchone()[0]
    evidence = build_evidence_pack("ods", silver.TARGET_DATASET, m102, conn=conn)
    bundle, filename = build_evidence_export_bundle(evidence)

    assert filename.startswith(f"ods-evidence-{silver.TARGET_DATASET}-row-{m102}-")
    assert filename.endswith(".zip")
    with zipfile.ZipFile(io.BytesIO(bundle)) as archive:
        names = set(archive.namelist())
        assert {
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
        } <= names
        manifest = json.loads(archive.read("audit-manifest.json"))
        exported_evidence = json.loads(archive.read("evidence.json"))
        report = archive.read("evidence-report.html").decode("utf-8")
        transformation_yaml = archive.read("transformation.yml").decode("utf-8")
        trace_csv = archive.read("trace.csv").decode("utf-8")
        package_json = json.loads(archive.read("workflow-package/canonical-package.json"))
        ol_json = json.loads(archive.read("workflow-package/ol.json"))
        transformation_files = [
            name for name in archive.namelist()
            if name.startswith("workflow-package/transformations/")
        ]

    assert manifest["export_type"] == "ods-audit-evidence-bundle"
    assert manifest["target"]["table"] == silver.TARGET_DATASET
    assert exported_evidence["target_row"]["payload"]["order_id"] == "M102"
    assert "ODS Audit Evidence" in report
    assert "business-date-merge-v1" in transformation_yaml
    assert "target: ods.business_date_order_merge" in transformation_yaml
    assert demo["silver"][1]["file"]["s3_raw_path"] in trace_csv
    assert package_json["package_name"] == silver.PACKAGE_NAME
    assert "business-date-merge-v1" in package_json["transformation_yamls"]
    assert ol_json["format"] == "ol"
    assert transformation_files


def test_workflow_package_versions_are_bound_to_runtime_runs(conn):
    true_merge.reset_state(conn)
    silver.reset_state(conn)

    true_demo = true_merge.run_demo(conn, commit=False)
    silver_demo = silver.run_demo(conn, commit=False)

    packages = {
        row[0]: row
        for row in conn.execute(
            """
            SELECT wp.package_name,
                   wpv.version,
                   wpv.status,
                   wpv.package_hash,
                   wpv.ol_hash,
                   wpv.canonical_package,
                   wpv.ol_json
            FROM cp.workflow_package_version wpv
            JOIN cp.workflow_package wp
              ON wp.workflow_package_id = wpv.workflow_package_id
            WHERE wpv.workflow_package_version_id = ANY(%s::uuid[])
            """,
            ([true_demo["workflow_package_version_id"], silver_demo["workflow_package_version_id"]],),
        )
    }
    assert packages[true_merge.PACKAGE_NAME][1] == true_merge.PACKAGE_VERSION
    assert packages[true_merge.PACKAGE_NAME][2] == "active"
    assert packages[true_merge.PACKAGE_NAME][3]
    assert packages[true_merge.PACKAGE_NAME][4]
    assert packages[true_merge.PACKAGE_NAME][5]["business_key"] == ["business_date", "order_id"]
    assert packages[true_merge.PACKAGE_NAME][6]["format"] == "ol"
    assert "true-merge-v1" in packages[true_merge.PACKAGE_NAME][5]["transformation_yamls"]
    assert packages[silver.PACKAGE_NAME][5]["storage_policy"]["silver_retains_history"] is True
    assert "business-date-merge-v1" in packages[silver.PACKAGE_NAME][5]["transformation_yamls"]
    assert "enriched-orders-v1" in packages[silver.PACKAGE_NAME][5]["transformation_yamls"]
    assert packages[silver.PACKAGE_NAME][6]["workflow"] == silver.PACKAGE_NAME

    true_workflow_run_ids = [item["workflow_run_id"] for item in true_demo["executions"]]
    silver_workflow_run_ids = silver_demo["workflow_run_ids"]
    bound = dict(conn.execute(
        """
        SELECT workflow_run_id, workflow_package_version_id
        FROM cp.run_log
        WHERE workflow_run_id = ANY(%s)
        GROUP BY workflow_run_id, workflow_package_version_id
        """,
        (true_workflow_run_ids + silver_workflow_run_ids,),
    ))
    for workflow_run_id in true_workflow_run_ids:
        assert bound[workflow_run_id] == uuid.UUID(true_demo["workflow_package_version_id"])
    for workflow_run_id in silver_workflow_run_ids:
        assert bound[workflow_run_id] == uuid.UUID(silver_demo["workflow_package_version_id"])


def test_every_package_output_transform_has_transformation_yaml(conn):
    true_merge.reset_state(conn)
    silver.reset_state(conn)
    true_demo = true_merge.run_demo(conn, commit=False)
    silver_demo = silver.run_demo(conn, commit=False)

    for demo in (true_demo, silver_demo):
        transform_versions = {
            row[0] for row in conn.execute(
                """
                SELECT DISTINCT l.transform_version
                FROM cp.lineage_link l
                JOIN cp.run_log r ON r.run_id = l.consumer_run_id
                WHERE r.workflow_run_id = ANY(%s)
                  AND l.transform_version IS NOT NULL
                """,
                (demo["workflow_run_ids"] if "workflow_run_ids" in demo else [item["workflow_run_id"] for item in demo["executions"]],),
            )
        }
        package = conn.execute(
            """
            SELECT canonical_package
            FROM cp.workflow_package_version
            WHERE workflow_package_version_id = %s
            """,
            (demo["workflow_package_version_id"],),
        ).fetchone()[0]
        yaml_versions = set(package["transformation_yamls"])
        assert transform_versions <= yaml_versions


def test_package_diagnostics_are_clean_for_bound_workflows(conn):
    true_merge.reset_state(conn)
    silver.reset_state(conn)
    true_demo = true_merge.run_demo(conn, commit=False)
    silver_demo = silver.run_demo(conn, commit=False)

    workflow_ids = [item["workflow_run_id"] for item in true_demo["executions"]]
    workflow_ids.extend(silver_demo["workflow_run_ids"])

    assert build_package_diagnostics(conn, workflow_ids) == []


def test_schema_evolution_and_maintenance_keep_historical_packages_auditable(conn):
    silver.reset_state(conn)
    demo = silver.run_demo(conn, commit=False)
    v2_file = silver.raw_file(
        "E-1700",
        [{"order_id": "M105", "customer_id": "C014", "amount": 10.50, "currency": "GBP"}],
        "2026-06-04T17:00:00+01:00",
    )
    workflow_e = str(uuid.uuid4())
    silver.write_silver(conn, file=v2_file, workflow_run_id=workflow_e, commit=False)
    package_v2 = silver.bind_schema_v2_workflow(conn, workflow_run_id=workflow_e, commit=False)
    maintenance = silver.compact_inactive_target_storage(
        conn,
        workflow_run_id=str(uuid.uuid4()),
        silver_outputs=demo["silver"],
        commit=False,
    )

    assert maintenance["workflow_package_version_id"] == package_v2
    statuses = dict(conn.execute(
        """
        SELECT version, status
        FROM cp.workflow_package wp
        JOIN cp.workflow_package_version wpv
          ON wpv.workflow_package_id = wp.workflow_package_id
        WHERE wp.package_name = %s
        """,
        (silver.PACKAGE_NAME,),
    ))
    assert statuses["1.0.0"] == "retired"
    assert statuses["2.0.0"] == "active"
    assert build_package_diagnostics(conn, [*demo["workflow_run_ids"], workflow_e]) == []


def test_package_diagnostics_detect_missing_binding_and_hash_drift(conn):
    true_merge.reset_state(conn)
    demo = true_merge.run_demo(conn, commit=False)
    workflow_id = demo["executions"][0]["workflow_run_id"]
    package_version_id = demo["workflow_package_version_id"]

    conn.execute(
        """
        UPDATE cp.run_log
        SET workflow_package_version_id = NULL
        WHERE workflow_run_id = %s
          AND pipeline_type = 'ingestion'
        """,
        (workflow_id,),
    )
    conn.execute(
        """
        UPDATE cp.workflow_package_version
        SET canonical_package = jsonb_set(canonical_package, '{diagnostic_mutation}', 'true'::jsonb)
        WHERE workflow_package_version_id = %s
        """,
        (package_version_id,),
    )

    diagnostics = build_package_diagnostics(conn, [workflow_id])
    check_names = {item["check_name"] for item in diagnostics}
    assert "workflow_run_missing_package_version" in check_names
    assert "workflow_package_hash_drift" in check_names


def test_silver_business_date_rerun_delete_rebuild_keeps_lineage(conn):
    silver.reset_state(conn)
    demo = silver.run_demo(conn, commit=False)

    correction_file = silver.raw_file(
        "C-1530",
        [{"order_id": "M101", "customer_id": "C011", "amount": 49.95}],
        "2026-06-04T15:30:00+01:00",
    )
    workflow_c = str(uuid.uuid4())
    silver_c = silver.write_silver(
        conn,
        file=correction_file,
        workflow_run_id=workflow_c,
        commit=False,
    )
    target_c = silver.rebuild_target_slice(
        conn,
        workflow_run_id=workflow_c,
        silver_outputs=[*demo["silver"], silver_c],
        label="15:30 corrected business-date target rebuild",
        commit=False,
    )

    active_slice = conn.execute(
        """
        SELECT lineage_link_id
        FROM ods.target_visibility
        WHERE domain = %s
          AND dataset = %s
          AND replacement_scope = 'slice'
          AND replacement_key = %s
          AND status = 'Y'
        """,
        (silver.DOMAIN, silver.TARGET_DATASET, str(silver.BUSINESS_DATE)),
    ).fetchone()[0]
    assert active_slice == uuid.UUID(target_c["link_id"])

    old_target_rows = conn.execute(
        f"""
        SELECT count(*)
        FROM ods.{silver.TARGET_DATASET}
        WHERE _ods_lineage_link_id IN (%s, %s)
        """,
        (demo["target"][0]["link_id"], demo["target"][1]["link_id"]),
    ).fetchone()[0]
    assert old_target_rows == 0

    current = list(conn.execute(
        f"""
        SELECT payload->>'order_id', payload->>'source_batch', payload->>'source_silver_output_link_id'
        FROM ods.{silver.TARGET_DATASET}
        ORDER BY payload->>'order_id'
        """
    ))
    assert ("M101", "C-1530", silver_c["link_id"]) in current
    assert len(current) == 5
    assert _raw_paths_for_output(conn, silver_c["link_id"]) == {correction_file["s3_raw_path"]}


def test_late_correction_rebuilds_detail_and_aggregate_with_lineage(conn):
    silver.reset_state(conn)
    demo = silver.run_demo(conn, commit=False)

    correction_file = silver.raw_file(
        "C-1530",
        [{"order_id": "M102", "customer_id": "C012", "amount": 218.10}],
        "2026-06-04T15:30:00+01:00",
    )
    workflow_c = str(uuid.uuid4())
    silver_c = silver.write_silver(conn, file=correction_file, workflow_run_id=workflow_c, commit=False)
    target_c = silver.rebuild_target_slice(
        conn,
        workflow_run_id=workflow_c,
        silver_outputs=[*demo["silver"], silver_c],
        label="15:30 late correction target rebuild",
        commit=False,
    )
    aggregate_c = silver.aggregate_current_target(
        conn,
        workflow_run_id=workflow_c,
        target_output=target_c,
        label="15:30 late correction aggregate rebuild",
        commit=False,
    )

    m102 = conn.execute(
        f"""
        SELECT payload->>'source_batch', (payload->>'amount')::numeric
        FROM ods.{silver.TARGET_DATASET}
        WHERE payload->>'order_id' = 'M102'
        """
    ).fetchone()
    assert m102 == ("C-1530", Decimal("218.10"))

    c012_total = conn.execute(
        f"""
        SELECT (payload->>'total_amount')::numeric
        FROM ods.{silver.AGG_DATASET}
        WHERE payload->>'customer_id' = 'C012'
        """
    ).fetchone()[0]
    assert c012_total == Decimal("218.10")
    assert _raw_paths_for_output(conn, aggregate_c["link_id"]) == {
        demo["silver"][0]["file"]["s3_raw_path"],
        demo["silver"][1]["file"]["s3_raw_path"],
        correction_file["s3_raw_path"],
    }


def test_tombstone_removes_row_and_reduces_aggregate_with_lineage(conn):
    silver.reset_state(conn)
    demo = silver.run_demo(conn, commit=False)

    tombstone_file = silver.raw_file(
        "D-1600",
        [{"order_id": "M103", "customer_id": "C010", "amount": 0, "operation": "delete"}],
        "2026-06-04T16:00:00+01:00",
    )
    workflow_d = str(uuid.uuid4())
    silver_d = silver.write_silver(conn, file=tombstone_file, workflow_run_id=workflow_d, commit=False)
    target_d = silver.rebuild_target_slice(
        conn,
        workflow_run_id=workflow_d,
        silver_outputs=[*demo["silver"], silver_d],
        label="16:00 tombstone target rebuild",
        commit=False,
    )
    aggregate_d = silver.aggregate_current_target(
        conn,
        workflow_run_id=workflow_d,
        target_output=target_d,
        label="16:00 tombstone aggregate rebuild",
        commit=False,
    )

    remaining = [
        row[0] for row in conn.execute(
            f"SELECT payload->>'order_id' FROM ods.{silver.TARGET_DATASET} ORDER BY payload->>'order_id'"
        )
    ]
    assert remaining == ["M100", "M101", "M102", "M104"]
    c010 = conn.execute(
        f"""
        SELECT (payload->>'order_count')::int, (payload->>'total_amount')::numeric
        FROM ods.{silver.AGG_DATASET}
        WHERE payload->>'customer_id' = 'C010'
        """
    ).fetchone()
    assert c010 == (1, Decimal("112.40"))
    assert tombstone_file["s3_raw_path"] in _raw_paths_for_output(conn, aggregate_d["link_id"])


def test_multi_source_enrichment_traces_order_and_reference_sources(conn):
    silver.reset_state(conn)
    demo = silver.run_demo(conn, commit=False)
    reference_file = silver.raw_file(
        "REF-0800",
        [
            {"customer_id": "C010", "customer_name": "Ada Lovelace", "segment": "premium"},
            {"customer_id": "C011", "customer_name": "Grace Hopper", "segment": "standard"},
            {"customer_id": "C012", "customer_name": "Katherine Johnson", "segment": "premium"},
            {"customer_id": "C013", "customer_name": "Mary Jackson", "segment": "standard"},
        ],
        "2026-06-04T08:00:00+01:00",
        dataset=silver.REFERENCE_DATASET,
    )
    workflow_ref = str(uuid.uuid4())
    reference = silver.write_silver(conn, file=reference_file, workflow_run_id=workflow_ref, commit=False)
    enriched = silver.enrich_current_orders(
        conn,
        workflow_run_id=str(uuid.uuid4()),
        target_output=demo["target"][1],
        reference_output=reference,
        commit=False,
    )

    row = conn.execute(
        f"""
        SELECT payload->>'customer_name',
               payload->>'source_order_output_link_id',
               payload->>'source_reference_output_link_id'
        FROM ods.{silver.ENRICHED_DATASET}
        WHERE payload->>'order_id' = 'M102'
        """
    ).fetchone()
    assert row == ("Katherine Johnson", demo["target"][1]["link_id"], reference["link_id"])
    raw_paths = _raw_paths_for_output(conn, enriched["link_id"])
    assert reference_file["s3_raw_path"] in raw_paths
    assert demo["silver"][1]["file"]["s3_raw_path"] in raw_paths


def test_schema_evolution_binds_new_package_version_without_rewriting_old_runs(conn):
    silver.reset_state(conn)
    demo = silver.run_demo(conn, commit=False)
    v2_file = silver.raw_file(
        "E-1700",
        [{"order_id": "M105", "customer_id": "C014", "amount": 10.50, "currency": "GBP"}],
        "2026-06-04T17:00:00+01:00",
    )
    workflow_e = str(uuid.uuid4())
    silver_e = silver.write_silver(conn, file=v2_file, workflow_run_id=workflow_e, commit=False)
    package_v2 = silver.bind_schema_v2_workflow(conn, workflow_run_id=workflow_e, commit=False)

    old_package_ids = {
        row[0] for row in conn.execute(
            "SELECT DISTINCT workflow_package_version_id FROM cp.run_log WHERE workflow_run_id = ANY(%s)",
            (demo["workflow_run_ids"],),
        )
    }
    assert old_package_ids == {uuid.UUID(demo["workflow_package_version_id"])}

    v2_package = conn.execute(
        """
        SELECT version, canonical_package
        FROM cp.workflow_package_version
        WHERE workflow_package_version_id = %s
        """,
        (package_v2,),
    ).fetchone()
    assert v2_package[0] == "2.0.0"
    assert v2_package[1]["schema_version"] == "orders.v2"
    assert silver_e["rows"][0]["currency"] == "GBP"


def test_dlq_in_silver_merge_then_replay_corrected_row(conn):
    silver.reset_state(conn)
    bad_file = silver.raw_file(
        "BAD-0905",
        [
            {"order_id": "M200", "customer_id": "C020", "amount": 12.0},
            {"order_id": "M201", "customer_id": "C021", "amount": -1.0},
        ],
        "2026-06-04T09:05:00+01:00",
    )
    workflow_bad = str(uuid.uuid4())
    result = silver.write_silver_with_dlq(conn, file=bad_file, workflow_run_id=workflow_bad, commit=False)
    assert len(result["dlq_ids"]) == 1
    assert result["good"]["rows"][0]["order_id"] == "M200"

    corrected_file = silver.raw_file(
        "REPLAY-1000",
        [{"order_id": "M201", "customer_id": "C021", "amount": 21.0}],
        "2026-06-04T10:00:00+01:00",
    )
    workflow_replay = str(uuid.uuid4())
    replay = silver.write_silver(conn, file=corrected_file, workflow_run_id=workflow_replay, commit=False)
    dlq.resolve(
        conn,
        dlq_id=result["dlq_ids"][0],
        status="resolved",
        resolved_by_run_id=replay["run_id"],
        resolved_by_output_link_id=replay["link_id"],
        commit=False,
    )
    status = conn.execute(
        "SELECT status, resolved_by_run_id, resolved_by_output_link_id FROM cp.dlq WHERE dlq_id=%s",
        (result["dlq_ids"][0],),
    ).fetchone()
    assert status == ("resolved", uuid.UUID(replay["run_id"]), uuid.UUID(replay["link_id"]))
    assert _raw_paths_for_output(conn, replay["link_id"]) == {corrected_file["s3_raw_path"]}


def test_backfill_multiple_business_dates_keeps_visibility_per_date(conn):
    silver.reset_state(conn)
    day1 = silver.BUSINESS_DATE - dt.timedelta(days=1)
    file_day1 = silver.raw_file(
        "BACKFILL-D1",
        [{"order_id": "M001", "customer_id": "C001", "amount": 30.0}],
        "2026-06-03T09:00:00+01:00",
        business_date=day1,
    )
    file_day2 = silver.raw_file(
        "BACKFILL-D2",
        [{"order_id": "M002", "customer_id": "C002", "amount": 40.0}],
        "2026-06-04T09:00:00+01:00",
    )
    workflow_1 = str(uuid.uuid4())
    silver_1 = silver.write_silver(conn, file=file_day1, workflow_run_id=workflow_1, commit=False)
    target_1 = silver.rebuild_target_slice(
        conn,
        workflow_run_id=workflow_1,
        silver_outputs=[silver_1],
        label="backfill day 1",
        business_date=day1,
        commit=False,
    )
    workflow_2 = str(uuid.uuid4())
    silver_2 = silver.write_silver(conn, file=file_day2, workflow_run_id=workflow_2, commit=False)
    target_2 = silver.rebuild_target_slice(
        conn,
        workflow_run_id=workflow_2,
        silver_outputs=[silver_2],
        label="backfill day 2",
        commit=False,
    )
    active = set(conn.execute(
        """
        SELECT business_date::text, lineage_link_id
        FROM ods.target_visibility
        WHERE domain = %s
          AND dataset = %s
          AND status = 'Y'
        """,
        (silver.DOMAIN, silver.TARGET_DATASET),
    ))
    assert (str(day1), uuid.UUID(target_1["link_id"])) in active
    assert (str(silver.BUSINESS_DATE), uuid.UUID(target_2["link_id"])) in active


def test_inactive_target_compaction_leaves_silver_history_traceable(conn):
    silver.reset_state(conn)
    demo = silver.run_demo(conn, commit=False)

    inactive_target_links = [demo["target"][0]["link_id"]]
    inactive_rows = conn.execute(
        f"""
        SELECT count(*)
        FROM ods.{silver.TARGET_DATASET}
        WHERE _ods_lineage_link_id = ANY(%s::uuid[])
        """,
        (inactive_target_links,),
    ).fetchone()[0]
    assert inactive_rows == 0

    silver_rows = conn.execute(
        f"SELECT count(*) FROM ods.{silver.SILVER_DATASET}"
    ).fetchone()[0]
    assert silver_rows == 6
    assert _raw_paths_for_output(conn, demo["silver"][0]["link_id"]) == {
        demo["silver"][0]["file"]["s3_raw_path"]
    }


def test_formal_compaction_workflow_records_inactive_outputs_and_silver_anchors(conn):
    silver.reset_state(conn)
    demo = silver.run_demo(conn, commit=False)

    compaction = silver.compact_inactive_target_storage(
        conn,
        workflow_run_id=str(uuid.uuid4()),
        silver_outputs=demo["silver"],
        commit=False,
    )

    assert compaction["audit_rows"], "compaction should record inactive target outputs"
    assert compaction["rows_deleted"] == 0

    audit_rows = list(conn.execute(
        """
        SELECT inactive_output_link_id, rows_deleted, retained_anchor_links, proof
        FROM cp.target_compaction_audit
        WHERE compaction_run_id = %s
        ORDER BY compaction_audit_id
        """,
        (compaction["run_id"],),
    ))
    assert len(audit_rows) == 1
    inactive_link, rows_deleted, retained_anchor_links, proof = audit_rows[0]
    assert inactive_link == uuid.UUID(demo["target"][0]["link_id"])
    assert rows_deleted == 0
    assert set(retained_anchor_links) == {output["link_id"] for output in demo["silver"]}
    assert proof["silver_table"] == silver.SILVER_TARGET

    run_package = conn.execute(
        "SELECT workflow_package_version_id FROM cp.run_log WHERE run_id = %s",
        (compaction["run_id"],),
    ).fetchone()[0]
    assert run_package == uuid.UUID(compaction["workflow_package_version_id"])
    for output in demo["silver"]:
        assert _raw_paths_for_output(conn, output["link_id"]) == {output["file"]["s3_raw_path"]}


def test_silver_aggregate_traces_through_detail_to_raw(conn):
    silver.reset_state(conn)
    demo = silver.run_demo(conn, commit=False)

    aggregate_rows = list(conn.execute(
        f"""
        SELECT payload->>'customer_id', (payload->>'order_count')::int
        FROM ods.{silver.AGG_DATASET}
        ORDER BY payload->>'customer_id'
        """
    ))
    assert aggregate_rows == [("C010", 2), ("C011", 1), ("C012", 1), ("C013", 1)]

    edge = conn.execute(
        """
        SELECT edge_type, upstream_lineage_link_id
        FROM cp.lineage_edge
        WHERE lineage_link_id = %s
        """,
        (demo["aggregate"]["aggregate_link_id"],),
    ).fetchone()
    assert edge == ("detail_to_aggregate", uuid.UUID(demo["target"][1]["link_id"]))

    raw_paths = _raw_paths_for_output(conn, demo["aggregate"]["link_id"])
    assert raw_paths == {
        demo["silver"][0]["file"]["s3_raw_path"],
        demo["silver"][1]["file"]["s3_raw_path"],
    }


def test_failed_publish_attempt_does_not_change_target_visibility(conn):
    silver.reset_state(conn)
    demo = silver.run_demo(conn, commit=False)

    failed_workflow = str(uuid.uuid4())
    failed_run = runs.start(
        conn,
        workflow_run_id=failed_workflow,
        pipeline_type="sink",
        domain=silver.DOMAIN,
        dataset=silver.TARGET_DATASET,
        business_date=silver.BUSINESS_DATE,
        trigger_type="manual",
        commit=False,
    )
    with pytest.raises(RuntimeError):
        with stages.stage_scope(conn, failed_run, "publish_business_date_target", commit=False) as stage:
            stage.record_in = 5
            stage.record_out = 0
            stage.metrics = {"reason": "simulated publish failure"}
            raise RuntimeError("simulated publish failure")
    runs.finalise(conn, failed_run, status="failed", record_count_out=0, commit=False)

    active_target_links = list(conn.execute(
        """
        SELECT lineage_link_id
        FROM ods.target_visibility
        WHERE domain = %s
          AND dataset = %s
          AND status = 'Y'
        """,
        (silver.DOMAIN, silver.TARGET_DATASET),
    ))
    assert active_target_links == [(uuid.UUID(demo["target"][1]["link_id"]),)]

    failed_visibility = conn.execute(
        """
        SELECT count(*)
        FROM ods.target_visibility
        WHERE workflow_run_id = %s
        """,
        (failed_workflow,),
    ).fetchone()[0]
    assert failed_visibility == 0


def test_artifact_catalogue_tracks_files_outputs_and_packages(conn):
    silver.reset_state(conn)
    demo = silver.run_demo(conn, commit=False)

    demo_file_ids = [output["file_id"] for output in demo["silver"]]
    demo_link_ids = (
        [output["link_id"] for output in demo["silver"]]
        + [target["link_id"] for target in demo["target"]]
        + [demo["aggregate"]["link_id"]]
    )
    artifacts = list(conn.execute(
        """
        SELECT artifact_type, artifact_role, uri, output_link_id, source_file_id,
               workflow_package_version_id
        FROM cp.dashboard_artifact_catalogue(NULL, NULL, %s, %s, %s)
        ORDER BY artifact_type, uri
        """,
        (demo_link_ids, demo_file_ids, [demo["workflow_package_version_id"]]),
    ))
    raw_uris = {row[2] for row in artifacts if row[0] == "raw_file"}
    output_uris = {row[2] for row in artifacts if row[0] == "postgres_table"}
    package_ids = {str(row[5]) for row in artifacts if row[0] == "workflow_package"}

    assert raw_uris >= {output["file"]["s3_raw_path"] for output in demo["silver"]}
    assert f"postgres://{silver.SILVER_TARGET}" in output_uris
    assert f"postgres://{silver.TARGET}" in output_uris
    assert f"postgres://{silver.AGG_TARGET}" in output_uris
    assert demo["workflow_package_version_id"] in package_ids
    assert {
        str(row[3]) for row in artifacts
        if row[0] == "postgres_table" and row[3] is not None
    } >= {
        output["link_id"] for output in demo["silver"]
    } | {
        target["link_id"] for target in demo["target"]
    } | {demo["aggregate"]["link_id"]}


def test_evidence_export_is_catalogued_for_auditor(conn):
    silver.reset_state(conn)
    silver.run_demo(conn, commit=False)

    row_id = conn.execute(
        f"""
        SELECT row_id
        FROM ods.{silver.TARGET_DATASET}
        WHERE payload->>'order_id' = 'M102'
        ORDER BY row_id DESC
        LIMIT 1
        """
    ).fetchone()[0]
    evidence = build_evidence_pack("ods", silver.TARGET_DATASET, row_id, conn=conn)
    bundle, filename = build_evidence_export_bundle(evidence)
    artifact_id = register_evidence_export_artifact(
        conn,
        evidence,
        bundle,
        filename,
        commit=False,
    )

    row = conn.execute(
        """
        SELECT artifact_type, artifact_role, uri, content_hash,
               output_link_id::text, metadata->>'filename'
        FROM cp.artifact_detail(%s)
        """,
        (artifact_id,),
    ).fetchone()
    assert row[0] == "evidence_bundle"
    assert row[1] == "auditor_export"
    assert row[2].startswith(f"evidence://ods.{silver.TARGET_DATASET}/row/{row_id}/")
    assert row[3] == hashlib.sha256(bundle).hexdigest()
    assert row[4] == evidence["output_link"]["output_link_id"]
    assert row[5] == filename
