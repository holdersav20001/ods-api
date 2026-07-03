# Workflow Runs And Artifacts Report

This example contains transfer-friendly Python code saved with an `.md`
extension.

Send this file:

```text
generate_workflow_runs_artifacts_report.md
```

Place it in the work ODS repository:

```text
ODS/examples/workflow_runs_artifacts_report/generate_workflow_runs_artifacts_report.md
```

Then rename it to:

```text
ODS/examples/workflow_runs_artifacts_report/generate_workflow_runs_artifacts_report.py
```

## What It Does

The script exports a Markdown report containing:

- workflow rollups from `cp.dashboard_workflows()`,
- runs and stages from `cp.dashboard_workflow_detail(workflow_run_id)`,
- output links and input edges,
- target visibility rows,
- artifacts from `cp.dashboard_artifact_catalogue(...)`.

It supports both `psycopg` v3 and `psycopg2`.

## Connection Settings

It first checks `DATABASE_URL`.

If that is not set, it uses the ODS variables:

```text
ODS_CP_HOST
ODS_CP_PORT
ODS_CP_DB
ODS_CP_USER
ODS_CP_PASSWORD
```

If those are not set, it falls back to standard `PG*` variables.

## Run

List recent workflows:

```powershell
python .\examples\workflow_runs_artifacts_report\generate_workflow_runs_artifacts_report.py --list-workflows
```

Generate a report for one workflow:

```powershell
python .\examples\workflow_runs_artifacts_report\generate_workflow_runs_artifacts_report.py --workflow-id "<workflow_run_id>"
```

Choose an output file:

```powershell
python .\examples\workflow_runs_artifacts_report\generate_workflow_runs_artifacts_report.py --workflow-id "<workflow_run_id>" --output ".\workflow_report.md"
```

