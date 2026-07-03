"""Generate a standalone HTML process model for one ODS workflow_run_id.

Run from repository root:
    python ./examples/workflow_process_model_html/generate_workflow_process_model_html.py --workflow-id "<workflow_run_id>"
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import pathlib
import re
import sys
import uuid
from html import escape
from typing import Any


REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from control.db import connect


EXAMPLE_ROOT = pathlib.Path(__file__).resolve().parent
DEFAULT_OUT_DIR = EXAMPLE_ROOT / "out"

BOX_W = 210
BOX_H = 58
RUN_W = 980
RUN_GAP = 92
ROW_GAP = 82
PAD_X = 42
PAD_Y = 42


def json_ready(value: Any) -> Any:
    if isinstance(value, (dt.date, dt.datetime, uuid.UUID)):
        return str(value)
    if isinstance(value, list):
        return [json_ready(item) for item in value]
    if isinstance(value, dict):
        return {str(key): json_ready(item) for key, item in value.items()}
    return value


def fetch_workflow_detail(workflow_run_id: str) -> dict[str, Any]:
    """Read the dashboard-ready workflow detail from the database."""
    with connect() as conn:
        row = conn.execute(
            "SELECT cp.dashboard_workflow_detail(%s)",
            [workflow_run_id],
        ).fetchone()
    if not row or row[0] is None:
        raise RuntimeError(f"workflow_run_id not found: {workflow_run_id}")
    return json_ready(row[0])


def short_id(value: Any) -> str:
    text = str(value or "")
    return text[:8] if len(text) > 8 else text


def short_path(value: Any, limit: int = 42) -> str:
    text = str(value or "-")
    text = re.sub(r"\s+", " ", text)
    if len(text) <= limit:
        return text
    return "..." + text[-(limit - 3):]


def split_label(text: str, max_chars: int = 26, max_lines: int = 3) -> list[str]:
    """Small word-wrapper for SVG text boxes."""
    words = str(text or "-").replace("/", "/ ").replace("_", "_ ").split()
    lines: list[str] = []
    current = ""
    for word in words:
        candidate = word if not current else f"{current} {word}"
        if len(candidate) <= max_chars:
            current = candidate
            continue
        if current:
            lines.append(current)
        current = word
        if len(lines) == max_lines - 1:
            break
    if current and len(lines) < max_lines:
        lines.append(current)
    if len(lines) == max_lines and len(" ".join(words)) > len(" ".join(lines)):
        lines[-1] = lines[-1][: max_chars - 1].rstrip() + "..."
    return lines or ["-"]


def run_label(run: dict[str, Any]) -> str:
    return f"{run.get('pipeline_type')} / {run.get('dataset')}"


def input_label(edge: dict[str, Any]) -> str:
    if edge.get("source_file_id"):
        return f"Raw file {short_id(edge.get('source_file_id'))}"
    upstream = edge.get("upstream_output_link_id")
    if upstream:
        return f"Input from output {short_id(upstream)}"
    source_ref = edge.get("source_ref") or {}
    return source_ref.get("slot_name") or edge.get("edge_type") or "Input"


def output_label(link: dict[str, Any]) -> str:
    target_ref = link.get("target_ref") or {}
    path = target_ref.get("path") or link.get("output_link_id")
    return f"{link.get('edge_type')} -> {short_path(path)}"


def group_workflow(detail: dict[str, Any]) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    runs = detail.get("runs") or []
    output_links = detail.get("output_links") or []
    links_by_run: dict[str, list[dict[str, Any]]] = {}
    for link in output_links:
        links_by_run.setdefault(str(link.get("consumer_run_id")), []).append(link)

    output_lookup = {str(link.get("output_link_id")): link for link in output_links}
    groups = []
    for index, run in enumerate(runs):
        run_id = str(run.get("run_id"))
        links = links_by_run.get(run_id, [])
        inputs = []
        seen = set()
        for link in links:
            for edge in link.get("input_edges") or []:
                key = (
                    edge.get("input_edge_id"),
                    edge.get("upstream_output_link_id"),
                    edge.get("source_file_id"),
                    edge.get("input_slot"),
                )
                if key in seen:
                    continue
                seen.add(key)
                inputs.append(edge)
        if run.get("file_id") and not any(edge.get("source_file_id") == run.get("file_id") for edge in inputs):
            inputs.insert(0, {
                "input_edge_id": f"run-file-{run_id}",
                "source_file_id": run.get("file_id"),
                "edge_type": "raw_file",
                "input_slot": 0,
                "source_ref": {"slot_name": "raw file"},
                "record_count": run.get("record_count_in"),
            })
        groups.append({
            "index": index,
            "run": run,
            "inputs": inputs,
            "outputs": links,
        })
    return groups, output_lookup


def row_positions(count: int, y: int) -> list[tuple[int, int]]:
    if count <= 0:
        return []
    total_w = count * BOX_W + (count - 1) * 26
    start_x = PAD_X + max(0, (RUN_W - total_w) // 2)
    return [(start_x + i * (BOX_W + 26), y) for i in range(count)]


def build_nodes_and_edges(detail: dict[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int, int]:
    groups, _output_lookup = group_workflow(detail)
    nodes: list[dict[str, Any]] = []
    edges: list[dict[str, Any]] = []
    input_node_by_edge: dict[str, str] = {}
    input_node_by_upstream_output: dict[str, list[str]] = {}
    output_node_by_output: dict[str, str] = {}

    y = PAD_Y
    for group in groups:
        run = group["run"]
        run_id = str(run.get("run_id"))
        input_positions = row_positions(len(group["inputs"]), y)
        for idx, edge in enumerate(group["inputs"]):
            node_id = f"input-{run_id}-{idx}"
            x, iy = input_positions[idx]
            nodes.append({
                "id": node_id,
                "kind": "input",
                "x": x,
                "y": iy,
                "title": input_label(edge),
                "subtitle": f"{edge.get('edge_type') or '-'} | rows {edge.get('record_count') or 0}",
                "detail": edge,
            })
            input_node_by_edge[str(edge.get("input_edge_id") or node_id)] = node_id
            upstream = edge.get("upstream_output_link_id")
            if upstream:
                input_node_by_upstream_output.setdefault(str(upstream), []).append(node_id)

        process_y = y + ROW_GAP
        process_id = f"process-{run_id}"
        nodes.append({
            "id": process_id,
            "kind": "process",
            "x": PAD_X + (RUN_W - BOX_W) // 2,
            "y": process_y,
            "title": run_label(run),
            "subtitle": f"{short_id(run_id)} | {run.get('status')} | out {run.get('record_count_out') or 0}",
            "detail": run,
        })
        for input_node in [node for node in nodes if node["id"].startswith(f"input-{run_id}-")]:
            edges.append({"from": input_node["id"], "to": process_id, "label": "consumes"})

        output_y = y + ROW_GAP * 2
        output_positions = row_positions(len(group["outputs"]), output_y)
        for idx, link in enumerate(group["outputs"]):
            node_id = f"output-{link.get('output_link_id')}"
            x, oy = output_positions[idx]
            nodes.append({
                "id": node_id,
                "kind": "output",
                "x": x,
                "y": oy,
                "title": output_label(link),
                "subtitle": f"{short_id(link.get('output_link_id'))} | rows {link.get('record_count') or 0}",
                "detail": link,
            })
            output_node_by_output[str(link.get("output_link_id"))] = node_id
            edges.append({"from": process_id, "to": node_id, "label": "produces"})

        y += ROW_GAP * 3 + RUN_GAP

    for output_link_id, output_node_id in output_node_by_output.items():
        for input_node_id in input_node_by_upstream_output.get(output_link_id, []):
            edges.append({"from": output_node_id, "to": input_node_id, "label": "feeds"})

    width = RUN_W + PAD_X * 2
    height = max(y + PAD_Y, 420)
    return nodes, edges, width, height


def node_center(node: dict[str, Any], bottom: bool = False, top: bool = False) -> tuple[int, int]:
    x = int(node["x"]) + BOX_W // 2
    if bottom:
        return x, int(node["y"]) + BOX_H
    if top:
        return x, int(node["y"])
    return x, int(node["y"]) + BOX_H // 2


def render_svg(nodes: list[dict[str, Any]], edges: list[dict[str, Any]], width: int, height: int) -> str:
    node_by_id = {node["id"]: node for node in nodes}
    parts = [
        f'<svg class="model" viewBox="0 0 {width} {height}" role="img" aria-label="Workflow process model">',
        """
        <defs>
          <marker id="arrow" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="8" markerHeight="8" orient="auto-start-reverse">
            <path d="M 0 0 L 10 5 L 0 10 z"></path>
          </marker>
        </defs>
        """,
    ]
    for edge in edges:
        source = node_by_id.get(edge["from"])
        target = node_by_id.get(edge["to"])
        if not source or not target:
            continue
        sx, sy = node_center(source, bottom=True)
        tx, ty = node_center(target, top=True)
        mid_y = sy + max(24, (ty - sy) // 2)
        path = f"M {sx} {sy} C {sx} {mid_y}, {tx} {mid_y}, {tx} {ty}"
        parts.append(f'<path class="edge" d="{path}" marker-end="url(#arrow)"></path>')
        if edge.get("label") == "feeds":
            lx = (sx + tx) // 2
            ly = mid_y - 6
            parts.append(f'<text class="edge-label" x="{lx}" y="{ly}">feeds</text>')

    for node in nodes:
        kind = escape(node["kind"])
        x = int(node["x"])
        y = int(node["y"])
        detail_json = escape(json.dumps(node.get("detail"), indent=2, sort_keys=True))
        parts.append(f'<g class="node {kind}" tabindex="0">')
        parts.append(f'<title>{detail_json}</title>')
        parts.append(f'<rect x="{x}" y="{y}" width="{BOX_W}" height="{BOX_H}" rx="7"></rect>')
        for line_index, line in enumerate(split_label(node["title"], max_chars=29, max_lines=2)):
            parts.append(
                f'<text class="node-title" x="{x + 14}" y="{y + 21 + line_index * 15}">{escape(line)}</text>'
            )
        parts.append(f'<text class="node-subtitle" x="{x + 14}" y="{y + 49}">{escape(short_path(node["subtitle"], 34))}</text>')
        parts.append("</g>")
    parts.append("</svg>")
    return "\n".join(parts)


def render_html(detail: dict[str, Any], workflow_run_id: str) -> str:
    nodes, edges, width, height = build_nodes_and_edges(detail)
    workflow = detail.get("workflow") or {}
    svg = render_svg(nodes, edges, width, height)
    data_json = escape(json.dumps(detail, indent=2, sort_keys=True))
    return f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>ODS Workflow Process Model</title>
  <style>
    :root {{
      color-scheme: light;
      --ink: #17212b;
      --muted: #5e6b78;
      --line: #98a7b7;
      --bg: #f7f8fa;
      --panel: #ffffff;
      --input: #e8f2ff;
      --process: #fff2db;
      --output: #e8f7ee;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: Arial, Helvetica, sans-serif;
      color: var(--ink);
      background: var(--bg);
    }}
    header {{
      padding: 24px 30px 12px;
      background: var(--panel);
      border-bottom: 1px solid #dfe5eb;
    }}
    h1 {{ margin: 0 0 8px; font-size: 24px; letter-spacing: 0; }}
    .meta {{
      display: flex;
      flex-wrap: wrap;
      gap: 10px;
      color: var(--muted);
      font-size: 13px;
    }}
    .pill {{
      border: 1px solid #d5dde5;
      border-radius: 999px;
      padding: 5px 9px;
      background: #fff;
    }}
    main {{ padding: 22px 30px 40px; }}
    .canvas {{
      overflow: auto;
      background: var(--panel);
      border: 1px solid #dfe5eb;
      border-radius: 8px;
      box-shadow: 0 1px 2px rgba(10, 20, 30, 0.04);
    }}
    .model {{ min-width: 100%; height: auto; display: block; }}
    .edge {{
      fill: none;
      stroke: var(--line);
      stroke-width: 1.8;
    }}
    marker path {{ fill: var(--line); }}
    .edge-label {{
      fill: var(--muted);
      font-size: 11px;
      text-anchor: middle;
      paint-order: stroke;
      stroke: #fff;
      stroke-width: 4px;
    }}
    .node rect {{
      stroke: #aab6c2;
      stroke-width: 1.2;
    }}
    .node.input rect {{ fill: var(--input); }}
    .node.process rect {{ fill: var(--process); }}
    .node.output rect {{ fill: var(--output); }}
    .node-title {{ fill: var(--ink); font-size: 12px; font-weight: 700; }}
    .node-subtitle {{ fill: var(--muted); font-size: 11px; }}
    details {{
      margin-top: 18px;
      background: var(--panel);
      border: 1px solid #dfe5eb;
      border-radius: 8px;
      padding: 12px 14px;
    }}
    summary {{ cursor: pointer; font-weight: 700; }}
    pre {{
      overflow: auto;
      white-space: pre-wrap;
      font-size: 12px;
      line-height: 1.45;
    }}
  </style>
</head>
<body>
  <header>
    <h1>ODS Workflow Process Model</h1>
    <div class="meta">
      <span class="pill">workflow: {escape(workflow_run_id)}</span>
      <span class="pill">domain: {escape(str(workflow.get("domain") or "-"))}</span>
      <span class="pill">business date: {escape(str(workflow.get("business_date") or "-"))}</span>
      <span class="pill">runs: {len(detail.get("runs") or [])}</span>
      <span class="pill">outputs: {len(detail.get("output_links") or [])}</span>
    </div>
  </header>
  <main>
    <div class="canvas">
      {svg}
    </div>
    <details>
      <summary>Workflow JSON</summary>
      <pre>{data_json}</pre>
    </details>
  </main>
</body>
</html>
"""


def safe_filename(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", value).strip("_") or "workflow"


def default_output_path(workflow_run_id: str) -> pathlib.Path:
    return DEFAULT_OUT_DIR / f"process_model_{safe_filename(workflow_run_id)}.html"


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate a static HTML ODS workflow process model.")
    parser.add_argument("--workflow-id", required=True, help="ODS workflow_run_id to render")
    parser.add_argument("--output", help="HTML output path")
    args = parser.parse_args()

    detail = fetch_workflow_detail(args.workflow_id)
    html = render_html(detail, args.workflow_id)
    output = pathlib.Path(args.output) if args.output else default_output_path(args.workflow_id)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(html, encoding="utf-8")
    print(str(output.resolve()))


if __name__ == "__main__":
    main()
