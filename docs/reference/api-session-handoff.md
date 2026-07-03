# ODS API Session Handoff

Date: 2026-06-06

## Repo Split

`C:\Users\Holde\development\ODS` is the reference control-plane and dashboard
application. Leave it stable unless intentionally changing the core model.

`C:\Users\Holde\development\ods-api` is the API implementation repo. It was
refreshed by copying the current `ODS` working tree, then repointing `origin` to:

```text
https://github.com/holdersav20001/ods-api.git
```

The previous `ods-api` folder was moved to:

```text
C:\Users\Holde\development\ods-api.backup-20260606-075750
```

That backup contains the first FastAPI prototype and tests. Do not delete it
until the API work has been ported into the refreshed repo.

## Current State

The refreshed `ods-api` now includes the latest local control-plane work from
`ODS`, including:

- workflow package migrations and helpers
- artifact catalogue migration and helpers
- live dashboard server
- presentation workflow runner
- full audit runner
- incremental merge and silver merge workflow patterns
- transformation YAML/package binding work

The refreshed repo intentionally does **not** yet include the FastAPI prototype
from the old `ods-api` folder.

## API Prototype To Port

Source files in the backup:

```text
C:\Users\Holde\development\ods-api.backup-20260606-075750\api\main.py
C:\Users\Holde\development\ods-api.backup-20260606-075750\api\__init__.py
C:\Users\Holde\development\ods-api.backup-20260606-075750\tests\test_api_app.py
```

The prototype exposed:

- `GET /health`
- `POST /files/register`
- `POST /runs/start`
- `PATCH /runs/{run_id}`
- `POST /runs/{run_id}/finish`
- `POST /runs/{run_id}/stages/start`
- `POST /runs/{run_id}/stages/{stage_log_id}/finish`
- `POST /outputs`
- `POST /targets/{schema}/{table}/write`
- `POST /reconciliation/sink-link`
- `POST /reconciliation/workflow`
- `POST /target-visibility/activate`
- `POST /dlq/quarantine`
- `POST /dlq/{dlq_id}/resolve`
- `GET /workflows`
- `GET /workflows/{workflow_run_id}`
- `GET /workflows/{workflow_run_id}/diagnostics`
- `GET /outputs/{output_link_id}/trace`
- `GET /files/{file_id}/impact`
- `GET /targets/{schema}/{table}/rows/{row_id}/trace`
- `GET /airflow/runs/{dag_run_id}?dag_id=...`

It also added `fastapi` and `uvicorn` to `requirements.txt`.

## Recommended Next Steps

1. Port the FastAPI prototype from the backup into the refreshed `ods-api`.
2. Adapt it to the newer control-plane surface now present in this repo:
   workflow packages, artifact catalogue, and live dashboard read functions.
3. Thread `additional_info` through the API write requests. Migration
   `037_control_additional_info.sql` adds `additional_info jsonb not null
   default '{}'::jsonb` to the control-plane tables; the API should let
   applications populate it without changing canonical contract columns.
4. Add API endpoints for workflow contracts/packages and artifact catalogue:
   - list workflow packages
   - get workflow package detail
   - list artifacts with filters
   - get artifact detail
   - export evidence bundle for a workflow/output/row
5. Keep API writes thin over `control/` wrappers and `cp.*` SQL functions.
6. Use consistent JSON error envelopes:

```json
{
  "error": {
    "code": "validation_error",
    "message": "Request validation failed",
    "details": {}
  }
}
```

7. Add focused API tests that mock/override the DB dependency for HTTP contract
   behavior, plus a smaller live-DB integration suite for true round trips.
8. Start the API locally with:

```powershell
python -m uvicorn api.main:app --host 127.0.0.1 --port 8100
```

## Caution

Do not reset or rewrite `C:\Users\Holde\development\ODS` while working on
`ods-api`. The intent is to keep `ODS` as the stable reference app and evolve the
API separately.
