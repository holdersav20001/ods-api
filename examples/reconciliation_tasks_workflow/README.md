# Reconciliation Tasks For Presentation

This example adds visible reconciliation task runs to an existing workflow.

The normal control-plane design stores reconciliation in:

```text
cp.reconciliation_log
```

That is correct for audit, but it can be hard to present because the dashboard
shows task/run boxes from:

```text
cp.run_log
cp.run_stage_log
```

This helper creates extra presentation-friendly runs in the same
`workflow_run_id`, with pipeline types such as:

```text
reconciliation_ingest
reconciliation_sink_link
reconciliation_workflow
```

Each new run has a stage called:

```text
reconciliation
```

and records a matching reconciliation row copied from the original check.

## Run

From the repository root:

```powershell
python .\examples\reconciliation_tasks_workflow\add_reconciliation_tasks.py --workflow-id "24756d41-02ee-4bab-ba02-cef98920b783"
```

Then refresh the dashboard.

## Notes

- This does not change target rows.
- This does not change lineage links.
- It adds presentation task rows to `cp.run_log` and `cp.run_stage_log`.
- It is idempotent by default: if presentation reconciliation tasks already
  exist for the workflow, it stops unless `--allow-existing` is passed.

