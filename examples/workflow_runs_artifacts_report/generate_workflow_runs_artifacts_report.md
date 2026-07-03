"""Generate a Markdown report of ODS workflows, runs, links, and artifacts.

This file is Python code saved with an .md extension for transfer. Rename it to
generate_workflow_runs_artifacts_report.py before running.

Examples:
    python ./examples/workflow_runs_artifacts_report/generate_workflow_runs_artifacts_report.py --list-workflows
    python ./examples/workflow_runs_artifacts_report/generate_workflow_runs_artifacts_report.py --workflow-id "<workflow_run_id>"

The script supports psycopg v3 and psycopg2.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import pathlib
import sys
import uuid
from typing import Any


EXAMPLE_ROOT = pathlib.Path(__file__).resolve().parent
DEFAULT_OUT_DIR = EXAMPLE_ROOT / "out"


def connect():
    """Connect using psycopg v3 when available, otherwise psycopg2.

    Environment priority:
      1. DATABASE_URL
      2. ODS_CP_HOST / ODS_CP_PORT / ODS_CP_DB / ODS_CP_USER / ODS_CP_PASSWORD
      3. PGHOST / PGPORT / PGDATABASE / PGUSER / PGPASSWORD
    """
    database_url = os.getenv("DATABASE_URL")
    try:
        import psycopg

        if database_url:
            return psycopg.connect(database_url, connect_timeout=int(os.getenv("ODS_CP_CONNECT_TIMEOUT", "5")))
        return psycopg.connect(
            host=os.getenv("ODS_CP_HOST", os.getenv("PGHOST", "localhost")),
            port=int(os.getenv("ODS_CP_PORT", os.getenv("PGPORT", "5440"))),
            dbname=os.getenv("ODS_CP_DB", os.getenv("PGDATABASE", "ods_cp")),
            user=os.getenv("ODS_CP_USER", os.getenv("PGUSER", "ods")),
            password=os.getenv("ODS_CP_PASSWORD", os.getenv("PGPASSWORD", "ods")),
            connect_timeout=int(os.getenv("ODS_CP_CONNECT_TIMEOUT", "5")),
        )
    except ImportError:
        import psycopg2

        if database_url:
            return psycopg2.connect(database_url, connect_timeout=int(os.getenv("ODS_CP_CONNECT_TIMEOUT", "5")))
        return psycopg2.connect(
            host=os.getenv("ODS_CP_HOST", os.getenv("PGHOST", "localhost")),
            port=int(os.getenv("ODS_CP_PORT", os.getenv("PGPORT", "5440"))),
            dbname=os.getenv("ODS_CP_DB", os.getenv("PGDATABASE", "ods_cp")),
            user=os.getenv("ODS_CP_USER", os.getenv("PGUSER", "ods")),
            password=os.getenv("ODS_CP_PASSWORD", os.getenv("PGPASSWORD", "ods")),
            connect_timeout=int(os.getenv("ODS_CP_CONNECT_TIMEOUT", "5")),
        )


def rows_as_dicts(cursor) -> list[dict[str, Any]]:
    names = [desc[0] for desc in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def json_ready(value: Any) -> Any:
    if isinstance(value, (dt.date, dt.datetime, uuid.UUID)):
        return str(value)
    if isinstance(value, list):
        return [json_ready(item) for item in value]
    if isinstance(value, dict):
        return {str(key): json_ready(item) for key, item in value.items()}
    return value


def parse_jsonb(value: Any) -> Any:
    if isinstance(value, str):
        return json.loads(value)
    return json_ready(value)


def execute_one(conn, sql: str, params: list[Any] | tuple[Any, ...] = ()) -> Any:
    with conn.cursor() as cur:
        cur.execute(sql, params)
        row = cur.fetchone()
    return row[0] if row else None


def execute_rows(conn, sql: str, params: list[Any] | tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return rows_as_dicts(cur)


def list_workflows(conn, limit: int) -> list[dict[str, Any]]:
    return execute_rows(
        conn,
        """
        SELECT workflow_run_id, domain, business_date::text, run_count,
               output_count, input_count, target_visibility_count,
               succeeded_count, failed_count, running_count,
               first_started_at::text, last_finished_at::text,
               datasets, pipeline_types
        FROM cp.dashboard_workflows()
        ORDER BY first_started_at DESC NULLS LAST, workflow_run_id
        LIMIT %s
        """,
        [limit],
    )


def workflow_detail(conn, workflow_run_id: str) -> dict[str, Any]:
    detail = execute_one(conn, "SELECT cp.dashboard_workflow_detail(%s)", [workflow_run_id])
    if detail is None:
        raise RuntimeError(f"workflow_run_id not found: {workflow_run_id}")
    return parse_jsonb(detail)


def artifact_catalogue(conn, detail: dict[str, Any], workflow_run_id: str) -> list[dict[str, Any]]:
    """Read artifacts through the dashboard function, with a table fallback."""
    run_ids = [run.get("run_id") for run in detail.get("runs", []) if run.get("run_id")]
    output_link_ids = [
        link.get("output_link_id")
        for link in detail.get("output_links", [])
        if link.get("output_link_id")
    ]
    file_ids = [
        run.get("file_id")
        for run in detail.get("runs", [])
        if run.get("file_id")
    ]
    package_ids = [
        run.get("workflow_package_version_id")
        for run in detail.get("runs", [])
        if run.get("workflow_package_version_id")
    ]
    try:
        return execute_rows(
            conn,
            "SELECT * FROM cp.dashboard_artifact_catalogue(%s,%s,%s,%s,%s)",
            [[workflow_run_id], run_ids or None, output_link_ids or None, file_ids or None, package_ids or None],
        )
    except Exception:
        conn.rollback()
        return execute_rows(
            conn,
            """
            SELECT artifact_id::text, artifact_type, artifact_role, domain, dataset,
                   business_date::text, uri, content_hash, format, storage_state,
                   workflow_run_id, producer_run_id::text, output_link_id::text,
                   source_file_id::text, workflow_package_version_id::text,
                   metadata, created_at::text, updated_at::text
            FROM cp.artifact_catalogue
            WHERE workflow_run_id = %s
               OR producer_run_id::text = ANY(%s)
               OR output_link_id::text = ANY(%s)
               OR source_file_id::text = ANY(%s)
            ORDER BY created_at, artifact_type, uri
            """,
            [workflow_run_id, run_ids or [], output_link_ids or [], file_ids or []],
        )


def short(value: Any, limit: int = 80) -> str:
    text = "" if value is None else str(value)
    text = text.replace("\n", " ")
    return text if len(text) <= limit else text[: limit - 3] + "..."


def md_table(headers: list[str], rows: list[list[Any]]) -> str:
    if not rows:
        return "_None._\n"
    lines = [
        "| " + " | ".join(headers) + " |",
        "| " + " | ".join(["---"] * len(headers)) + " |",
    ]
    for row in rows:
        cells = [short(cell).replace("|", "\\|") for cell in row]
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines) + "\n"


def render_workflow_list(workflows: list[dict[str, Any]]) -> str:
    lines = ["# ODS Workflows", ""]
    lines.append(md_table(
        ["workflow_run_id", "domain", "business_date", "runs", "outputs", "inputs", "failed", "datasets"],
        [
            [
                row.get("workflow_run_id"),
                row.get("domain"),
                row.get("business_date"),
                row.get("run_count"),
                row.get("output_count"),
                row.get("input_count"),
                row.get("failed_count"),
                ", ".join(row.get("datasets") or []),
            ]
            for row in workflows
        ],
    ))
    return "\n".join(lines)


def render_detail_report(detail: dict[str, Any], artifacts: list[dict[str, Any]], workflow_run_id: str) -> str:
    workflow = detail.get("workflow") or {}
    runs = detail.get("runs") or []
    output_links = detail.get("output_links") or []
    visibility = detail.get("target_visibility") or []

    lines = [
        f"# ODS Workflow Report",
        "",
        f"- workflow_run_id: `{workflow_run_id}`",
        f"- domain: `{workflow.get('domain')}`",
        f"- business_date: `{workflow.get('business_date')}`",
        f"- runs: `{len(runs)}`",
        f"- output_links: `{len(output_links)}`",
        f"- artifacts: `{len(artifacts)}`",
        "",
        "## Runs",
        "",
        md_table(
            ["run_id", "pipeline_type", "dataset", "status", "in", "out", "stages"],
            [
                [
                    run.get("run_id"),
                    run.get("pipeline_type"),
                    run.get("dataset"),
                    run.get("status"),
                    run.get("record_count_in"),
                    run.get("record_count_out"),
                    len(run.get("stages") or []),
                ]
                for run in runs
            ],
        ),
        "## Stages",
        "",
    ]

    stage_rows = []
    for run in runs:
        for stage in run.get("stages") or []:
            stage_rows.append([
                run.get("run_id"),
                run.get("pipeline_type"),
                stage.get("stage"),
                stage.get("status"),
                stage.get("record_count_in"),
                stage.get("record_count_out"),
            ])
    lines.append(md_table(["run_id", "run_type", "stage", "status", "in", "out"], stage_rows))

    lines.extend(["## Output Links", ""])
    lines.append(md_table(
        ["output_link_id", "run_id", "edge_type", "sink", "rows", "target"],
        [
            [
                link.get("output_link_id"),
                link.get("consumer_run_id"),
                link.get("edge_type"),
                link.get("sink_type"),
                link.get("record_count"),
                (link.get("target_ref") or {}).get("path"),
            ]
            for link in output_links
        ],
    ))

    lines.extend(["## Input Edges", ""])
    edge_rows = []
    for link in output_links:
        for edge in link.get("input_edges") or []:
            edge_rows.append([
                edge.get("input_edge_id"),
                link.get("output_link_id"),
                edge.get("upstream_output_link_id"),
                edge.get("source_file_id"),
                edge.get("edge_type"),
                edge.get("record_count"),
            ])
    lines.append(md_table(
        ["input_edge_id", "output_link_id", "upstream_output", "source_file", "edge_type", "rows"],
        edge_rows,
    ))

    lines.extend(["## Target Visibility", ""])
    lines.append(md_table(
        ["visibility_id", "dataset", "target", "status", "replacement_key", "output_link_id"],
        [
            [
                row.get("visibility_id"),
                row.get("dataset"),
                row.get("target_name"),
                row.get("status"),
                row.get("replacement_key"),
                row.get("output_link_id"),
            ]
            for row in visibility
        ],
    ))

    lines.extend(["## Artifacts", ""])
    lines.append(md_table(
        ["artifact_id", "type", "role", "dataset", "state", "uri", "output_link_id"],
        [
            [
                row.get("artifact_id"),
                row.get("artifact_type"),
                row.get("artifact_role"),
                row.get("dataset"),
                row.get("storage_state"),
                row.get("uri"),
                row.get("output_link_id"),
            ]
            for row in artifacts
        ],
    ))

    lines.extend(["## Raw JSON", "", "<details><summary>workflow detail</summary>", "", "```json"])
    lines.append(json.dumps(json_ready(detail), indent=2, sort_keys=True))
    lines.extend(["```", "", "</details>", ""])
    return "\n".join(lines)


def safe_filename(value: str) -> str:
    return "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in value) or "workflow"


def default_output_path(workflow_run_id: str | None) -> pathlib.Path:
    name = safe_filename(workflow_run_id or "workflow_list")
    return DEFAULT_OUT_DIR / f"{name}_runs_artifacts_report.md"


def main() -> None:
    parser = argparse.ArgumentParser(description="Export ODS workflow runs and artifacts to Markdown.")
    parser.add_argument("--workflow-id", help="workflow_run_id to report")
    parser.add_argument("--list-workflows", action="store_true", help="write a workflow list instead of one workflow detail")
    parser.add_argument("--limit", type=int, default=25, help="number of workflows for --list-workflows")
    parser.add_argument("--output", help="Markdown output path")
    args = parser.parse_args()

    if not args.list_workflows and not args.workflow_id:
        parser.error("provide --workflow-id or --list-workflows")

    with connect() as conn:
        if args.list_workflows:
            markdown = render_workflow_list(list_workflows(conn, args.limit))
            output = pathlib.Path(args.output) if args.output else default_output_path(None)
        else:
            detail = workflow_detail(conn, args.workflow_id)
            artifacts = artifact_catalogue(conn, detail, args.workflow_id)
            markdown = render_detail_report(detail, artifacts, args.workflow_id)
            output = pathlib.Path(args.output) if args.output else default_output_path(args.workflow_id)

    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(markdown, encoding="utf-8")
    print(str(output.resolve()))


if __name__ == "__main__":
    main()
