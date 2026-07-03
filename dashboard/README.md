# ODS Workflow Dashboard

React dashboard for the ODS control plane. The current API-backed local setup
uses FastAPI on port `8100` and serves the existing dashboard on port `8110`
through `api_site.server`.

## Run

Start the API:

```powershell
uvicorn api.main:app --host 127.0.0.1 --port 8100
```

Start the old dashboard wrapper:

```powershell
python -m api_site.server
```

Open the dashboard:

```text
http://127.0.0.1:8110/
```

The wrapper serves the existing `dashboard/` files and proxies `/api/*` to
FastAPI. The older standalone dashboard server can still be run when needed:

```powershell
python -m dashboard.server
```

Standalone dashboard URL:

```text
http://localhost:8099/index.html
```

The header source selector defaults to **Live Postgres**. The committed JSON
files remain available as legacy/offline fixtures, but production confidence is
based on live Postgres.

The live API endpoint is:

```text
http://127.0.0.1:8110/api/snapshot
```

Auditor row evidence is available per stamped target row:

```text
http://127.0.0.1:8110/api/evidence?schema=ods&table=business_date_order_merge&row_id=403
```

The same evidence can be rendered as an auditor-friendly HTML report:

```text
http://127.0.0.1:8110/api/evidence-report?schema=ods&table=business_date_order_merge&row_id=403
```

A downloadable evidence bundle is also available:

```text
http://127.0.0.1:8110/api/evidence-export?schema=ods&table=business_date_order_merge&row_id=403
```

The bundle is a zip archive containing `audit-manifest.json`, `evidence.json`,
`evidence-report.html`, `transformation.yml`,
trace/source/visibility/reconciliation CSVs, and the canonical workflow package
JSON plus generated OL JSON and all package transformation YAML files.

Workflow contracts are shown in **Advanced -> Workflow Contracts**. They include
canonical package JSON, generated OL JSON, transformation YAML, package hashes,
bound runtime runs, and diagnostics.

Formal inactive-target compaction writes durable rows to
`cp.target_compaction_audit`, recording the compaction run, inactive output link,
rows deleted, retained silver/source anchors, and proof metadata.

The tested workflow patterns are documented in
`docs/reference/workflow-patterns-tested.md`.

API and SQL-function usage are documented in:

- `docs/reference/api-usage.md`
- `docs/reference/control-functions-usage.md`
- `docs/reference/dashboard-db-functions.md`

It reads `cp.run_log`, `cp.run_stage_log`, `cp.output_link` /
`cp.input_edge`, `cp.file_catalogue`, `ods.target_visibility`, and stamped
`ods.*` target tables using the connection in `control.db.connect()`.

## Live Rebuild And Audit

Run the live presentation workflows without touching snapshots:

```powershell
python -m db.apply --drop
python -m harness.run_presentation_workflows
```

Run the full core audit:

```powershell
python -m harness.full_audit
```

This performs a clean rebuild, reruns all presentation workflows, checks live
diagnostics, and runs pytest. Use `--skip-tests` for the faster live-only audit.

## Offline Snapshot Fixtures

Snapshots are not the primary path. They are retained for offline demos and
fixture compatibility. The dashboard can load known snapshots via:

- Header **source** dropdown (top of the page), or
- the `?data=` query param, e.g.
  `http://localhost:8099/index.html?data=policy-claims-workflow.json`.

Known offline snapshots:

```text
dashboard/data/demo-workflow.json               (default; customer/transaction)
dashboard/data/policy-claims-workflow.json      (insurance policy/claims, Airflow)
dashboard/data/policy-claims-dlq-workflow.json  (insurance DLQ quarantine + replay)
```

Refresh offline snapshots only when intentionally updating fixtures:

```powershell
python -m dashboard.refresh_snapshots
```

This refreshes all offline dropdown snapshots from the same live Postgres-backed
shape used by `/api/snapshot`, including workflow packages, audit status, and
package diagnostics. To refresh one snapshot only:

```powershell
python -m dashboard.refresh_snapshots insurance_dlq
```

### DLQ / quarantine + replay

The DLQ snapshot demonstrates the quarantine path. When it is loaded, the
**Workflow Diagram** tab shows:

- a red **DLQ / quarantine** banner summarising the quarantined records
  (`scenario.quarantined_claim_id`), the stage that failed
  (`scenario.dlq_stage`), the `dlq_id` / DLQ S3 target, and whether a
  `trigger_type='replay'` execution resolved it (open â†’ resolved), and
- the `edge_type='quarantine'` output link rendered as a red **DLQ** card in
  the producing run's column.

The status (open vs resolved) is derived entirely from the snapshot â€” a
quarantine output link plus a succeeded replay run â€” with no live query.

Expected sections:

- `executions`: three normal loads plus one Day 2 transaction refeed
- `runs`: `run_log` rows with nested stages
- `links`: output links with nested input edges
- `tables`: target rows from `ods.customer_transaction` and
  `ods.customer_transaction_daily`
- `files`: raw file catalogue rows used by the workflows
- `traces`: raw-file trace rows keyed by output link id

## Tabs

- **Workflows:** workflow-level metrics, contract status, artefact counts,
  source files, target rows, orchestration identity, JSON, and OL export.
- **Process Model:** task, stage, input, output, and transformation YAML cards.
- **Target Rows:** row-level history and output-link traceability.
- **Artifacts:** live artefact catalogue with filters and CSV/JSON export.
- **Templates:** implementation examples.
- **Documentation:** common questions from the design discussion, plus a
  read-side **Diagnostics & docs** panel listing the support SQL functions
  (`cp.dashboard_workflows`, `cp.developer_diagnostics`,
  `cp.dashboard_output_trace`, `cp.dashboard_file_usage`,
  `cp.dashboard_target_row_trace`, `cp.dashboard_airflow_lookup`) and pointers
  to the write-contract and runbook docs.

- **Advanced:** presentation overview, workflow patterns, metadata map, control
  links, run flow, workflow diagram, Airflow DAG, developer model, and workflow
  contracts.

## Changed-Only Refeed

The demo refeed processes the corrected transaction file, but the target upsert
writes only rows whose payload changed. Unchanged target rows keep their
original `_ods_output_link_id`; changed rows show a superseded output and a
latest output in row history.

## Orchestrator identity

Airflow-driven runs carry orchestrator identity (`orchestrator_type/dag_id/run_id/
task_id/try_number/map_index/url`). When present the dashboard surfaces it as:

- an `orchestrator={...}` argument in the Developer Model `runs.start(...)` snippet, and
- an `ods_orchestrator` run facet in the OpenLineage (OL) export.

Non-orchestrated runs are unaffected (no extra argument, no facet).

## Naming

- **Output link:** what a run produced.
- **Input edge:** what an output was made from.
- **upstream_output_link_id:** a previous output consumed as an input.
- **_ods_output_link_id:** the output id stamped on a target row.
