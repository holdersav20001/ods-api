# ODS Control-Plane Reference Platform

A working, Spark-free **ODS control-plane reference platform** on Postgres. It is
a complete, runnable, tested implementation of the metadata layer an
Airflow/Glue/Spark estate would call into to record **what ran, what it
produced, what it consumed, and what is business-active right now** â€” with exact
row-level traceability.

It proves, end to end and under test:

- **restartable workflow control** â€” runs and stages tracked in `cp.run_log` /
  `cp.run_stage_log`, grouped by `workflow_run_id`.
- **exact input/output lineage** â€” `cp.output_link` (what a run produced) and
  `cp.input_edge` (what that output consumed), walked link-to-link.
- **target row traceability** â€” every `ods.*` row is stamped with
  `_ods_output_link_id` / `_ods_workflow_run_id`, so any row traces back to the
  raw file it came from.
- **active/inactive target visibility** â€” `ods.target_visibility` records which
  output is business-active, activated only after a run **succeeds** and its
  reconciliation is **ok**.
- **changed-only refeed** â€” a corrected file replaces only the intended business
  scope; unchanged business keys keep their original output (lineage is never
  rewritten â€” it is immutable audit truth).
- **DLQ / data-quality handling** â€” bad rows are quarantined to `cp.dlq` with a
  first-class quarantine output_link, stay traceable to the raw input, and can
  be replayed/resolved.
- **schema validation** â€” rows are validated against `cp.schema_contract`.
- **developer ergonomics** â€” thin Python wrappers in `control/` and a context-
  manager SDK in `control/sdk.py`.
- **support diagnostics** â€” read-only SQL functions to trace and diagnose
  (`cp.dashboard_*`, `cp.developer_diagnostics`).

## What This Repo Is NOT

This is a **reference platform**, not the production service. It deliberately
does **not** include (these belong to a future repository):

- the production FastAPI write **API service**,
- a **Redis**-backed service,
- an **OpenLineage** ingestion service as the source of truth,
- a multi-tenant production deployment.

The dashboard defaults to a live Postgres projection through the local dashboard
server. Postgres control tables remain the source of truth; JSON snapshots and
OpenLineage exports are derived views. See
`docs/specs/2026-06-03-working-platform-completion-plan.md` ("Repository
Boundary" / "Non-Goals") for the boundary.

### The future API / Redis / OpenLineage repo

A separate, future repository will host the production write **API** (the
control-plane write contract served over HTTP), a **Redis**-backed hot path for
identity/locking, and **OpenLineage** ingestion. That repo will *consume* this
platform's contract â€” the ordered write sequence documented in
`docs/reference/control-plane-write-contract.md` â€” rather than reinvent it. This
repo exists to make that contract concrete, correct, and tested first.

---

## Quick Start

```powershell
# 1. Postgres must be running (see "Start Postgres" below)
# 2. Create the schema + apply all migrations
python -m db.apply --drop
# 3. Run the tests
python -m pytest -q
# 4. Run the live presentation workflows without refreshing snapshots
python -m harness.run_presentation_workflows
# 5. Open the dashboard
python -m dashboard.server
#    then browse http://localhost:8099/index.html
```

## Start Postgres

The control plane runs against a Postgres 15+ database. In this environment it
is the docker container **`avivaods-postgres-1`**, exposed on TCP port **5440**
(container 5432 -> host 5440). Default connection:

```text
host=localhost   port=5440   dbname=ods_cp   user=ods   password=ods
```

Start the container if it is not already up:

```powershell
docker start avivaods-postgres-1
```

> **`docker exec` may be unavailable on this host.** Do **not** rely on
> `docker exec ... psql`. Everything below talks to Postgres over **TCP on
> `localhost:5440`** (psycopg / `python -m db.apply`), which is the supported
> path. The container only needs to be *running and port-mapped*.

Override the connection with environment variables if needed:

```powershell
$env:ODS_CP_HOST="localhost"
$env:ODS_CP_PORT="5440"
$env:ODS_CP_DB="ods_cp"
$env:ODS_CP_USER="ods"
$env:ODS_CP_PASSWORD="ods"
```

## Apply Migrations

`db/apply.py` connects over TCP and applies the ordered migrations in
`db/migrations/` (001 through 033). Because `docker exec` is unavailable, this is
**the** way to (re)create the schema:

```powershell
# Drop and recreate ods_cp from scratch, then apply 001-033.
python -m db.apply --drop
```

The most recent migrations: **028** adds a deterministic `seq` tie-break to
run-grain discovery; **029** fixes the DLQ diagnostics (input-edge exemption +
null-workflow attribution); **030** corrects audit SQL (quarantineâ†’raw trace,
schema-version sort, visibility-conflict group-by, `validate_rows`/dual-ODS
guard); **031** rebuilds `reconcile_workflow` on a fact-spine (raw-in vs
sink+dlq-out across the whole workflow); **032** fixes schema-contract latest
selection and rejects vacuous workflow reconciliation; **033** adds schema
`validation_rules` and clearer target-row trace exceptions.

Run `python -m db.apply --drop` for a reliably-clean database before running the
full test suite or regenerating snapshots.

## Tests

```powershell
python -m pytest -q
```

Expected: **389 passed, 1 skipped, 1 xfailed**. Run `python -m db.apply --drop`
first for a deterministic, clean database.

Useful focused suites:

```powershell
python -m pytest tests\test_customer_transaction_workflow.py -q
python -m pytest tests\test_dlq_lifecycle.py tests\test_diagnostics.py -q
python -m pytest tests\test_refeed_policy.py tests\test_target_visibility.py -q
```

---

## Demos

Each demo is a self-contained, domain-scoped workflow harness. Running a harness
**resets only its own domain's** generated rows, drives the full control-plane
write contract through the `control/` wrappers, and records workflow contracts,
schemas, transformation YAML, artifacts, lineage links, and target visibility in
Postgres.

| Demo | Command | Snapshot | Story |
|---|---|---|---|
| Customer / Transaction | `python -m harness.customer_transaction_workflow --out dashboard/data/demo-workflow.json` | `demo-workflow.json` | 3 normal days + a Day-2 transaction **refeed** (changed-only) |
| Insurance Policy / Claims | `python -m harness.policy_claims_workflow --out dashboard/data/policy-claims-workflow.json` | `policy-claims-workflow.json` | Airflow-orchestrated runs + refeed; `orchestrator_*` identity recorded |
| Policy / Claims **DLQ** | `python -m harness.policy_claims_dlq_workflow --out dashboard/data/policy-claims-dlq-workflow.json` | `policy-claims-dlq-workflow.json` | schema-validation, **quarantine** a bad row, then **replay/resolve** it |

For the presentation dataset, rebuild the live database without refreshing JSON
fixtures:

```powershell
python -m db.apply --drop
python -m harness.run_presentation_workflows
```

Run the full production-control audit with:

```powershell
python -m harness.full_audit
```

The presentation workflow set includes customer transactions, policy claims,
DLQ/replay, true incremental merge, and silver-backed merge. Offline JSON
snapshots remain available for fixture compatibility, but they are not the
production path.

## Dashboard

The dashboard is a browser app served by a lightweight local Python server. The
default source is live Postgres through `/api/snapshot`; committed JSON files are
only fallback/offline fixtures.

```powershell
python -m dashboard.server
```

```text
http://localhost:8099/index.html
```

Use the header source selector to choose live Postgres or an offline fixture.

Top-level tabs: **Workflows** (workflow metrics, contract status, source files,
artifacts, and OL export), **Process Model** (tasks, stages, input edges, output
links, schemas, and transformation YAML), **Target Rows** (business-key history
and output-link traceability), **Artifacts** (catalogue with filters and
CSV/JSON export), **Templates**, **Documentation**, and **Advanced**.


---

## The Write Contract (how a workflow records itself)

Every workflow task follows one ordered write sequence. The authoritative
mapping of each step to the exact `control/` wrapper is
**`docs/reference/control-plane-write-contract.md`**. In brief:

```text
1. register file        control.runs.register_file(...)
2. start run            control.runs.start(...)
3. start stage          with control.stages.stage_scope(...) as st:   (context manager)
4. application work          ... (set st.record_in / st.record_out / st.metrics)
5. finish stage         (automatic on stage_scope exit: succeeded, or failed on exception)
6. write output+inputs  control.lineage.write_output_link(...)  (or write_output_then_rows)
7. stamp target rows    (included in write_output_then_rows when there is a sink)
8. reconcile            control.recon.*
9. activate visibility  control.visibility.activate(...)        (if business-visible)
10. finish run          control.runs.finalise(...)
```

There is **no** `control.stages.start` / `control.stages.finish`: stage lifecycle
is the `control.stages.stage_scope(conn, run_id, stage, attempt=1)` context manager,
which opens the stage on enter and finishes it (`succeeded`, or `failed` and
re-raised on exception) on exit. `control/sdk.py` provides context managers
(`control.sdk.task(...)` for the run, and `run.stage(...)` over `stage_scope`)
that wrap steps 2/3/5/10 and mark runs/stages failed on exception. See also
`docs/reference/refeed-replacement-policy.md` for how a refeed decides which
prior active output it replaces.

## Support & Diagnostics SQL Functions

All read-only. These power both the dashboard and a developer/support engineer
working directly against Postgres (over TCP â€” `docker exec` is unavailable).
Validated and round-tripped in `tests/` (dashboard functions in migration 022;
diagnostics in 027, corrected by 029/030).

| Function | Purpose | Example |
|---|---|---|
| `cp.dashboard_workflows()` | One row per `workflow_run_id` with run/stage/output/input/visibility counts. | `SELECT * FROM cp.dashboard_workflows();` |
| `cp.dashboard_workflow_detail(workflow_run_id text)` | Full JSON for one workflow: its runs, stages, outputs, inputs, target visibility. | `SELECT cp.dashboard_workflow_detail('<wfid>');` |
| `cp.dashboard_output_trace(output_link_id uuid)` | Walk an output link back to its raw source file(s), one row per provenance hop. | `SELECT * FROM cp.dashboard_output_trace('<output_link_id>');` |
| `cp.dashboard_file_usage(file_id uuid)` | Every run/output/edge that consumed or produced from a raw file. | `SELECT * FROM cp.dashboard_file_usage('<file_id>');` |
| `cp.dashboard_target_row_trace(target_schema text, target_table text, row_id bigint)` | Resolve a target row to its output link, then walk provenance to raw. | `SELECT * FROM cp.dashboard_target_row_trace('ods','customer_transaction', 1);` |
| `cp.dashboard_airflow_lookup(dag_id text, dag_run_id text)` | Runs whose `orchestrator_*` identity matches an Airflow dag_run (`dag_id` may be NULL). | `SELECT * FROM cp.dashboard_airflow_lookup(NULL, '<dag_run_id>');` |
| `cp.developer_diagnostics(workflow_run_id text, target_table text DEFAULT NULL)` | Detect problems in a workflow: unfinished run/stage, missing stages, missing output links, bad target stamps, DLQ trace gaps, missing schema_version. | `SELECT * FROM cp.developer_diagnostics('<wfid>');` |

### Diagnose a workflow

`cp.developer_diagnostics('<workflow_run_id>')` returns
`(check_name, severity, object_type, object_id, message, details)` rows â€” one per
detected issue. Empty result = healthy. Optionally pass a target table to also
validate row stamping on it:

```sql
SELECT check_name, severity, message
FROM cp.developer_diagnostics('<workflow_run_id>', 'ods.customer_transaction');
```

### Trace a target row back to raw

```sql
-- hop / edge_type / output_link_id / ... / raw_s3_path, ordered curated -> raw
SELECT hop, edge_type, dataset, source_file_id, raw_s3_path
FROM cp.dashboard_target_row_trace('ods', 'customer_transaction', 1)
ORDER BY hop;
```

The last hop carries the non-NULL `source_file_id` / `raw_s3_path` â€” the
registered raw file the row ultimately came from.

> **Full support playbook:** `docs/reference/support-runbook.md` answers the five
> common support questions (given a `workflow_run_id`, an `output_link_id`, a
> target row, an Airflow `dag_run_id`, or a bad/DLQ row) with copy-paste queries.

---

## Repository Layout

```text
control/        thin Python wrappers + SDK over the cp.* write functions
control/queries/ reusable SQL (e.g. trace_row.sql â€” provenance walk to raw)
db/migrations/  001-033 ordered Postgres migrations (schema + functions)
db/apply.py     migration applier (TCP; python -m db.apply --drop)
harness/        presentation workflows, workflow contracts, and audit runner
dashboard/      live Postgres dashboard server + offline fixtures in dashboard/data/
tests/          pytest suite (run python -m db.apply --drop first)
docs/           specs, reviews, and reference docs (below)
```

## Documentation

- `docs/reference/developer-quickstart.md` - clean setup, demos, diagnostics,
  and release-check commands.
- `docs/reference/dashboard-db-functions.md` - read-only SQL function contract
  used by dashboard/support consumers.
- `docs/reference/api-driven-application-contract.md` - handoff contract for the
  future API-driven repository.

- `docs/reference/control-plane-write-contract.md` â€” the authoritative 10-step
  write contract and its exact wrapper mapping.
- `docs/reference/support-runbook.md` â€” the support runbook (five questions).
- `docs/reference/refeed-replacement-policy.md` â€” refeed/replay replacement
  policy (business-truth vs immutable lineage).
- `docs/reference/control-plane-cookbook/` â€” task-oriented how-tos.
- `docs/reference/control-plane-architecture-review.md` â€” architecture review.
- `docs/specs/2026-06-03-working-platform-completion-plan.md` â€” the completion
  plan / definition of done this repo implements.

---

## Design / History (secondary)

The original design framing â€” `workflow_run_id` groups one execution for
investigation; `output_link` + `input_edge` form the lineage graph across files,
tasks, days, and refeeds; the platform models the metadata layer that a real
Spark/Glue/Airflow estate would call into â€” remains accurate and is preserved as
the platform's core narrative above. The product naming (vs the physical column
names) is:

| Product name | Meaning | Physical compatibility |
|---|---|---|
| `output_link` | the output produced by a run | formerly `lineage_link` |
| `output_link_id` | id of the produced output | formerly `lineage_link_id` |
| `input_edge` | one input consumed by an output | formerly `lineage_edge` |
| `input_edge_id` | id of the relationship row | formerly `lineage_edge_id` |
| `upstream_output_link_id` | previous output used as input | formerly `upstream_lineage_link_id` |

This repository is not Spark, S3, Kafka, or a production scheduler. It is the
metadata/control-plane layer those systems would call. The full phase history and
design rationale live in `docs/specs/` and `docs/reference/`.
