# Control Functions Usage

This page explains how to use SQL functions directly when you are supporting,
auditing, or debugging the ODS control plane.

## API vs SQL Functions

Use the API when the caller is an application, dashboard, integration, or
service boundary.

Use SQL functions when you are already inside a database/support workflow and
need direct evidence:

- list workflow health
- inspect a single workflow
- trace an output link to raw files
- trace a target row to raw files
- map an Airflow dag run to ODS runs
- check developer diagnostics
- inspect file impact

The API read endpoints are intentionally thin wrappers over these functions.
That means a support engineer can reproduce most dashboard/API answers directly
from SQL.

## Connection

The local Postgres defaults are:

```text
host=localhost
port=5440
dbname=ods_cp
user=ods
password=ods
```

From Python:

```python
from control.db import connect

with connect() as conn:
    rows = conn.execute("SELECT * FROM cp.dashboard_workflows()").fetchall()
    for row in rows:
        print(row)
```

## Common Questions

### What workflows exist?

```sql
SELECT workflow_run_id, domain, business_date, run_count, output_count,
       input_count, failed_count, running_count, succeeded_count
FROM cp.dashboard_workflows()
ORDER BY first_started_at DESC;
```

Use this first when you do not yet know the `workflow_run_id`.

### What happened in one workflow?

```sql
SELECT cp.dashboard_workflow_detail('<workflow_run_id>');
```

This returns one JSON document containing workflow summary, runs, stages,
outputs, inputs, and target visibility.

### Is the workflow healthy?

```sql
SELECT check_name, severity, object_type, object_id, message
FROM cp.developer_diagnostics('<workflow_run_id>')
ORDER BY severity, check_name;
```

No rows means no issue was detected by the diagnostics function.

Pass a target table when row stamps should also be checked:

```sql
SELECT *
FROM cp.developer_diagnostics('<workflow_run_id>', 'ods.customer_transaction');
```

### What raw files produced an output?

```sql
SELECT hop, edge_type, output_link_id, consumer_run_id, dataset,
       source_file_id, raw_s3_path, is_cycle
FROM cp.dashboard_output_trace('<output_link_id>')
ORDER BY hop;
```

Healthy output traces should terminate at one or more rows with
`source_file_id` and `raw_s3_path`.

### What raw files produced a target row?

```sql
SELECT hop, edge_type, output_link_id, dataset, source_file_id, raw_s3_path
FROM cp.dashboard_target_row_trace('ods', '<target_table>', <row_id>)
ORDER BY hop;
```

This reads the target row's `_ods_output_link_id` and delegates to
`cp.dashboard_output_trace`.

### What did a raw file affect?

Direct consumers:

```sql
SELECT input_edge_id, output_link_id, workflow_run_id, dataset, edge_type
FROM cp.dashboard_file_usage('<file_id>');
```

Transitive downstream impact:

```sql
SELECT output_link_id, workflow_run_id, dataset, edge_type, target_ref
FROM cp.dashboard_file_impact('<file_id>');
```

Use impact when the question is: "If this raw file is wrong, what needs review?"

### Which ODS runs came from an Airflow dag run?

```sql
SELECT workflow_run_id, run_id, pipeline_type, dataset, status,
       orchestrator_task_id, started_at, finished_at
FROM cp.dashboard_airflow_lookup('<dag_id>', '<dag_run_id>')
ORDER BY started_at;
```

If the DAG id is unknown, pass `NULL` for the first argument.

## Function Reference

| Function | Use |
|---|---|
| `cp.dashboard_workflows()` | workflow list and health rollups |
| `cp.dashboard_workflow_detail(workflow_run_id)` | full workflow JSON |
| `cp.dashboard_output_trace(output_link_id)` | output-to-raw provenance |
| `cp.dashboard_target_row_trace(schema, table, row_id)` | target-row-to-raw provenance |
| `cp.dashboard_file_usage(file_id)` | direct raw file use |
| `cp.dashboard_file_impact(file_id)` | transitive raw file impact |
| `cp.dashboard_airflow_lookup(dag_id, dag_run_id)` | Airflow to ODS mapping |
| `cp.developer_diagnostics(workflow_run_id, target_table)` | support diagnostics |

The detailed function contract is in
`docs/reference/dashboard-db-functions.md`.

## Index Support

The read functions are designed around indexed identities:

- `workflow_run_id` for workflow detail and diagnostics
- `run_id` for stages and outputs
- `output_link_id` / `upstream_output_link_id` for provenance
- `source_file_id` for file usage and impact
- `_ods_output_link_id` on target rows for row trace-back
- Airflow identity columns for dag/run lookup

If a new function or API query is added, check that its joins and filters use
one of these indexed identities or add a matching migration. Keep the function
contract and API documentation updated together.

## Related Docs

- `docs/reference/api-usage.md`
- `docs/reference/dashboard-db-functions.md`
- `docs/reference/support-runbook.md`
- `docs/reference/control-plane-write-contract.md`
