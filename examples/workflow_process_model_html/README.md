# Workflow Process Model HTML Example

This example generates a standalone HTML process model for one ODS
`workflow_run_id`.

It reads the control-plane model directly from Postgres using:

```sql
SELECT cp.dashboard_workflow_detail('<workflow_run_id>');
```

The generated HTML is static. It does not need the API server or the dashboard.

## Run

From the ODS repository root:

```powershell
python .\examples\workflow_process_model_html\generate_workflow_process_model_html.py --workflow-id "<workflow_run_id>"
```

## If Python Files Are Blocked

This directory also includes a transfer-friendly copy:

```text
generate_workflow_process_model_html.md
```

Send that file, place it here:

```text
ODS/examples/workflow_process_model_html/generate_workflow_process_model_html.md
```

Then rename it to:

```text
ODS/examples/workflow_process_model_html/generate_workflow_process_model_html.py
```

By default the file is written to:

```text
examples/workflow_process_model_html/out/process_model_<workflow_run_id>.html
```

You can choose an explicit output path:

```powershell
python .\examples\workflow_process_model_html\generate_workflow_process_model_html.py --workflow-id "<workflow_run_id>" --output ".\process_model.html"
```

## What The Diagram Shows

For each run it shows:

- input boxes above the run,
- the process/task box in the middle,
- output boxes below the run,
- arrows showing direction,
- cross-run arrows from an upstream output to the downstream input that consumes it.

The script is intentionally dependency-free apart from the existing ODS
`control.db.connect()` helper.
