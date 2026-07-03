# File Placement Guide

Use this guide when sending or recreating the code package one file at a time.

Create this folder on the receiving side:

```text
ods-control-plane-code-20260608/
```

Then place each file at the exact relative path shown below.

| File To Send | Destination Path |
|---|---|
| `README.md` | `ods-control-plane-code-20260608/README.md` |
| `FILE_PLACEMENT.md` | `ods-control-plane-code-20260608/FILE_PLACEMENT.md` |
| `MANIFEST.sha256.txt` | `ods-control-plane-code-20260608/MANIFEST.sha256.txt` |
| `requirements.txt` | `ods-control-plane-code-20260608/requirements.txt` |
| `__init__.py` | `ods-control-plane-code-20260608/control/__init__.py` |
| `artifacts.py` | `ods-control-plane-code-20260608/control/artifacts.py` |
| `db.py` | `ods-control-plane-code-20260608/control/db.py` |
| `dlq.py` | `ods-control-plane-code-20260608/control/dlq.py` |
| `lineage.py` | `ods-control-plane-code-20260608/control/lineage.py` |
| `recon.py` | `ods-control-plane-code-20260608/control/recon.py` |
| `runs.py` | `ods-control-plane-code-20260608/control/runs.py` |
| `schema.py` | `ods-control-plane-code-20260608/control/schema.py` |
| `sdk.py` | `ods-control-plane-code-20260608/control/sdk.py` |
| `stages.py` | `ods-control-plane-code-20260608/control/stages.py` |
| `visibility.py` | `ods-control-plane-code-20260608/control/visibility.py` |
| `workflow_packages.py` | `ods-control-plane-code-20260608/control/workflow_packages.py` |
| `trace_row.sql` | `ods-control-plane-code-20260608/control/queries/trace_row.sql` |
| `control-functions-usage.md` | `ods-control-plane-code-20260608/docs/reference/control-functions-usage.md` |
| `control-plane-write-contract.md` | `ods-control-plane-code-20260608/docs/reference/control-plane-write-contract.md` |
| `dashboard-db-functions.md` | `ods-control-plane-code-20260608/docs/reference/dashboard-db-functions.md` |
| `production-control-plane-contract.md` | `ods-control-plane-code-20260608/docs/reference/production-control-plane-contract.md` |
| `support-runbook.md` | `ods-control-plane-code-20260608/docs/reference/support-runbook.md` |

## Install

From inside `ods-control-plane-code-20260608/`:

```powershell
pip install -r requirements.txt
```

The `control/` folder must remain a Python package. Do not omit
`control/__init__.py`.

## Pairing

Pair this code package with:

```text
ods-control-plane-schema-20260608/
```

The schema package creates the database objects. This code package calls those
objects through `psycopg`.
