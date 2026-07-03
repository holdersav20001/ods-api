# Production Control-Plane Contract

This repository is the ODS core control plane and presentation application. The
future API service lives separately; this repo proves the database contract,
workflow execution patterns, lineage, artefacts, and auditor evidence.

## Core Rules

1. Workflows write through sanctioned `control/` helpers.
2. Helper writes call `cp.*` database functions.
3. Important dashboard read boundaries use `cp.*` functions where they expose a
   stable audit contract.
4. Every workflow run is bound to one workflow contract/package version.
5. Every output link has a `transform_version`.
6. Every package stores transformation YAML for every output `transform_version`.
7. Every produced file/table/package/evidence bundle is catalogued as an
   artefact.
8. Auditor evidence walks from target row to output link, workflow contract,
   transformation YAML, source files, visibility, reconciliation, and artefacts.

## Repeatable Audit

Run the full core audit:

```powershell
python -m harness.full_audit
```

For a quicker live-Postgres rebuild without pytest:

```powershell
python -m harness.full_audit --skip-tests
```

The audit performs:

- clean schema rebuild with `python -m db.apply --drop`
- all presentation workflows via `python -m harness.run_presentation_workflows`
- live dashboard diagnostics
- full pytest suite unless `--skip-tests` is supplied

Expected live diagnostic state:

- `unbound_run_count = 0`
- `package_diagnostic_count = 0`
- `package_error_count = 0`
- `open_dlq_count = 0`

## Live Presentation Data

The dashboard should normally use Live Postgres. Snapshot JSON files are legacy
offline fixtures only; do not use them as the production confidence path.

Run the dashboard:

```powershell
python -m dashboard.server
```

Open:

```text
http://localhost:8099/
```

## Auditor Path

For a selected target row:

1. Read the stamped `_ods_output_link_id`.
2. Inspect the output link and its input edges.
3. Inspect the producer run and bound workflow contract.
4. Inspect `transformation_yamls[transform_version]`.
5. Trace input edges back to source files or upstream outputs.
6. Check visibility and reconciliation rows.
7. Export an evidence bundle when a portable audit pack is needed.

## Current Workflow Patterns

The production-style workflow set covers:

- customer/transaction multi-day load plus changed-only refeed
- policy/claims Airflow-style workflow plus changed-only refeed
- policy/claims DLQ quarantine and replay
- true incremental merge
- silver-backed merge, rerun, correction, tombstone, enrichment, schema
  evolution, backfill, and compaction patterns

The documented pattern list is maintained in
`docs/reference/workflow-patterns-tested.md`.
