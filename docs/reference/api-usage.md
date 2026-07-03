# ODS API Usage

This page describes the current local HTTP surface over the ODS control-plane
contract.

## Local Services

Run the FastAPI API on port `8100`:

```powershell
uvicorn api.main:app --host 127.0.0.1 --port 8100
```

Run the old dashboard wrapper on port `8110`:

```powershell
python -m api_site.server
```

Open the dashboard:

```text
http://127.0.0.1:8110/
```

The wrapper serves the existing dashboard files and proxies `/api/*` requests to
FastAPI. This keeps the old website on its own port and avoids interference with
other ODS services.

## When To Use The API

Use the API for application and integration paths:

- dashboard reads
- workflow/run status pages
- row evidence JSON, HTML, and exports
- artifact catalogue lookups
- workflow package inspection
- write paths where a caller should not connect directly to Postgres

Use SQL functions directly for DBA/support/debug work when a database client is
already available. See `docs/reference/control-functions-usage.md`.

## Dashboard API

These endpoints power the local dashboard and auditor links.

| Endpoint | Purpose |
|---|---|
| `GET /api/health` | Dashboard-facing health check |
| `GET /api/snapshot` | Full live dashboard snapshot |
| `GET /api/evidence?schema=ods&table=<table>&row_id=<id>` | Row evidence JSON |
| `GET /api/evidence-report?schema=ods&table=<table>&row_id=<id>` | Auditor HTML report |
| `GET /api/evidence-export?schema=ods&table=<table>&row_id=<id>` | ZIP evidence bundle and artifact registration |

Examples:

```powershell
Invoke-RestMethod http://127.0.0.1:8110/api/health
Invoke-RestMethod http://127.0.0.1:8110/api/snapshot
Invoke-RestMethod "http://127.0.0.1:8110/api/evidence?schema=ods&table=customer_transaction&row_id=1"
```

The same endpoints are available directly on FastAPI at `http://127.0.0.1:8100`
when the caller does not need the dashboard wrapper.

## Read API

These endpoints are thin HTTP wrappers over the read-side SQL functions.

| Endpoint | Maps To |
|---|---|
| `GET /workflows` | `cp.dashboard_workflows()` |
| `GET /workflows/{workflow_run_id}` | `cp.dashboard_workflow_detail(workflow_run_id)` |
| `GET /workflows/{workflow_run_id}/diagnostics` | `cp.developer_diagnostics(workflow_run_id, target_table)` |
| `GET /outputs/{output_link_id}/trace` | `cp.dashboard_output_trace(output_link_id)` |
| `GET /files/{file_id}/impact` | `cp.dashboard_file_impact(file_id)` |
| `GET /targets/{schema}/{table}/rows/{row_id}/trace` | `cp.dashboard_target_row_trace(schema, table, row_id)` |
| `GET /airflow/runs/{dag_run_id}?dag_id=<dag_id>` | `cp.dashboard_airflow_lookup(dag_id, dag_run_id)` |
| `GET /workflow-packages` | workflow package/version catalogue |
| `GET /workflow-packages/{workflow_package_version_id}` | workflow package detail |
| `GET /artifacts` | artifact catalogue, optionally filtered |
| `GET /artifacts/{artifact_id}` | artifact detail |
| `GET /evidence-bundles/export` | evidence export by workflow, output, or target row |

Examples:

```powershell
Invoke-RestMethod "http://127.0.0.1:8100/workflows?limit=20"
Invoke-RestMethod "http://127.0.0.1:8100/workflows/<workflow_run_id>"
Invoke-RestMethod "http://127.0.0.1:8100/outputs/<output_link_id>/trace"
Invoke-RestMethod "http://127.0.0.1:8100/artifacts?output_link_id=<output_link_id>"
```

## Write API

These endpoints are thin HTTP wrappers over `control/` Python wrappers and the
underlying `cp.*` write functions. They preserve the same ordering rules as the
write contract: create or resume the run, record stages, write output links and
input edges, stamp target rows, reconcile, then activate visibility.

| Endpoint | Purpose |
|---|---|
| `POST /files/register` | Register immutable raw file identity |
| `POST /runs/start` | Start or resume a logical control-plane run |
| `PATCH /runs/{run_id}` | Patch run status/count/error fields |
| `POST /runs/{run_id}/finish` | Finish a run |
| `POST /runs/{run_id}/stages/start` | Start a stage checkpoint |
| `POST /runs/{run_id}/stages/{stage_log_id}/finish` | Finish a stage checkpoint |
| `POST /outputs` | Write one `output_link` plus its `input_edge` rows |
| `POST /targets/{schema}/{table}/write` | Write output link, input edges, and target rows transactionally |
| `POST /reconciliation/sink-link` | Reconcile one output link |
| `POST /reconciliation/workflow` | Reconcile a workflow |
| `POST /target-visibility/activate` | Activate a business-visible slice |
| `POST /dlq/quarantine` | Quarantine failed payload and create DLQ lineage |
| `POST /dlq/{dlq_id}/resolve` | Resolve/replay/reject DLQ row |
| `POST /events/openlineage` | Ingest an OpenLineage event into ODS run metadata |

All write requests may include `additional_info` and most create-style requests
support `idempotency_key`. The API records idempotent responses so retries can
return the same id instead of minting duplicate control-plane rows.

## Error Shape

HTTP errors are returned as:

```json
{
  "error": {
    "code": "http_error",
    "message": "details here",
    "details": {}
  }
}
```

Validation errors use `code: "validation_error"` and include Pydantic validation
details.

## Related Docs

- `docs/reference/control-functions-usage.md`
- `docs/reference/dashboard-db-functions.md`
- `docs/reference/control-plane-write-contract.md`
- `docs/reference/api-driven-application-contract.md`
