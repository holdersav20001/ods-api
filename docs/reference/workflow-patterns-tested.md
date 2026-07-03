# Tested Workflow Patterns

This document records the workflow patterns currently exercised by the ODS
control plane and dashboard. The tests are implemented in
`tests/test_incremental_merge_workflows.py` and the live demonstration data is
served by `dashboard.server` from Postgres.

## Evidence Model

All patterns use the same audit spine:

- `cp.run_log` records each task/run and its workflow package version.
- `cp.run_stage_log` records stage-level counts and metrics.
- `cp.file_catalogue` records raw files.
- `cp.lineage_link` records each produced output.
- `cp.lineage_edge` records each input consumed by an output.
- `ods.target_visibility` records the active business view.
- Stamped `ods.*` rows carry `_ods_workflow_run_id`, `_ods_lineage_link_id`,
  `_ods_output_link_id`, and source payload fields where row-level proof is
  required.
- `cp.workflow_package_version` stores the canonical workflow package JSON and
  generated OL JSON for the run contract.
- The canonical workflow package also stores `transformation_yamls`, keyed by
  `cp.lineage_link.transform_version`, so an auditor can see the exact schema,
  mapping, merge/write mode, visibility rule, and reconciliation rule used by
  each output.

An auditor can use the dashboard row evidence endpoint:

```text
/api/evidence?schema=ods&table=<table>&row_id=<row_id>
```

or the HTML report endpoint:

```text
/api/evidence-report?schema=ods&table=<table>&row_id=<row_id>
```

## 1. True Incremental Merge

Harness: `harness.true_merge_workflow`

File A arrives first with rows `M100`, `M101`, and `M102`. File B arrives later
with rows `M102`, `M103`, and `M104`.

Expected behaviour:

- File B consumes only File B as its upstream input.
- The target physically contains both versions of `M102`.
- `ods.target_visibility` marks the File A `M102` row inactive and the File B
  `M102` row active.
- Row-level lineage for the active row traces to the raw file that supplied that
  row.

Why this matters:

This proves replacement-by-business-key while preserving the superseded row as
evidence.

## 2. Silver-Backed Business-Date Merge

Harness: `harness.silver_merge_workflow`

File A and File B are first written to the silver history table
`ods.silver_incremental_order_merge`. The current serving target
`ods.business_date_order_merge` is rebuilt for the business date from silver.

Expected behaviour:

- Silver is append-only history.
- The serving target is a replaceable business-date slice.
- Target visibility works at output/slice level, not row level.
- Current target rows carry `source_silver_output_link_id`, tying each visible
  row back to the exact silver output that supplied it.
- The output graph also names all silver outputs consumed to rebuild the slice.

Why this matters:

This is the high-volume pattern. Old inactive target storage can be compacted
later because the durable evidence remains in silver and control-plane lineage.

## 3. Failed Publish After Silver

Harness: `harness.silver_merge_workflow`

File B can be written to silver while the downstream target publish fails or is
not activated.

Expected behaviour:

- The new silver output exists and is traceable to raw File B.
- The active target visibility remains on the previous successful target output.
- No partially published business view becomes active.

Why this matters:

This proves silver can accept history without changing the business view until a
target publish completes.

## 4. Business-Date Rerun by Delete and Rebuild

Harness: `harness.silver_merge_workflow`

A correction file is written to silver and the business-date target slice is
deleted and rebuilt from silver.

Expected behaviour:

- The old target output is superseded in `ods.target_visibility`.
- The new target output is active for the same business date.
- Current rows trace to their source silver outputs.
- Reconciliation counts remain balanced.

Why this matters:

This is the practical rerun model for immutable visibility rows: do not mutate
old visibility; publish a new output and supersede the old one.

## 5. Late Correction

Harness: `harness.silver_merge_workflow`

File C arrives later and corrects `M102`.

Expected behaviour:

- Current `M102` comes from File C.
- Aggregate output is rebuilt from the corrected current target.
- Aggregate lineage traces through detail target back to File A, File B, and
  File C.

Why this matters:

This proves corrections flow through both detail and aggregate outputs without
losing raw-file evidence.

## 6. Tombstone / Delete

Harness: `harness.silver_merge_workflow`

File D carries a tombstone/delete operation for `M103`.

Expected behaviour:

- `M103` is removed from the current target slice.
- The aggregate count and total are reduced.
- The aggregate output still traces to the tombstone raw file.

Why this matters:

This proves deletes are auditable events, not silent disappearances.

## 7. Multi-Source Enrichment

Harness: `harness.silver_merge_workflow`

The current order target is enriched with `ods.customer_reference_silver`.

Expected behaviour:

- The enriched output consumes both the current order output and the customer
  reference silver output.
- Enriched rows carry `source_order_output_link_id` and
  `source_reference_output_link_id`.
- Raw-file trace includes both the order file path and the reference file path.

Why this matters:

This proves fan-in lineage across two upstream datasets.

## 8. Schema Evolution

Harness: `harness.silver_merge_workflow`

Workflow package version `2.0.0` adds a `currency` field.

Expected behaviour:

- New schema-v2 runs bind to package version `2.0.0`.
- Older runs remain bound to their original package version.
- Historical package versions remain auditable even after retirement.
- Package hashes detect mutation of stored package JSON or OL JSON.

Why this matters:

This proves data can be audited against the exact workflow/schema contract that
produced it.

## 9. DLQ and Replay

Harness: `harness.silver_merge_workflow`

A file contains one valid order and one invalid order. The invalid row is
quarantined, then later replayed with corrected data.

Expected behaviour:

- Bad rows are written to `cp.dlq`.
- Good rows continue to silver.
- Replay writes a corrected silver output.
- The DLQ row is resolved with `resolved_by_run_id` and
  `resolved_by_output_link_id`.
- The corrected output traces to the replay raw file.

Why this matters:

This proves an auditor can follow rejected data from failure to correction.

## 10. Multi-Business-Date Backfill

Harness: `harness.silver_merge_workflow`

Separate files are loaded for separate business dates.

Expected behaviour:

- Each business date has independent target visibility.
- A backfill for one date does not supersede another date.
- Target rows and visibility rows remain scoped by `business_date`.

Why this matters:

This proves historical backfills can run without disturbing current-day output.

## 11. Inactive Target Compaction

Harness: `harness.silver_merge_workflow`

Inactive target outputs can be compacted after the active business view has
moved on.

Expected behaviour:

- Only inactive target storage is deleted.
- Silver history remains.
- `cp.target_compaction_audit` records the compaction run, inactive output link,
  rows deleted, retained silver anchors, and proof metadata.
- The compacted output remains explainable through retained silver/source
  lineage.

Why this matters:

This is the storage-footprint pattern: compact expensive target storage while
retaining audit evidence in silver and lineage metadata.

## 12. Legacy Package Binding

Harnesses:

- `harness.customer_transaction_workflow`
- `harness.policy_claims_workflow`
- `harness.policy_claims_dlq_workflow`

Older live demo workflows existed before workflow-package storage was added.
They are now bound to explicit legacy package records.

Expected behaviour:

- Every `cp.run_log` row has a `workflow_package_version_id`.
- Global package diagnostics are clean.
- Legacy runs remain auditable without rewriting their lineage or target data.

Why this matters:

This keeps the dashboard presentation clean while preserving the historical
shape of older demonstrations.

## Audit Coverage

## Schema And Transformation Coverage

For the true merge and silver-backed merge workflows, every emitted output
`transform_version` has a matching transformation YAML entry in the bound
workflow package.

The YAML covers:

- input schema and required columns
- validation rules
- business or merge keys
- joins, filters, tombstone handling, and winner rules
- source-to-target payload mappings
- `_ods_*` lineage stamp mappings
- Postgres sink write mode
- target visibility activation/supersession behaviour
- reconciliation expectations

This includes Postgres sink writes. A Postgres insert/rebuild/upsert is treated
as a transformation because it adds ODS stamps, chooses write mode, maps payload
fields, and activates target visibility.

The row evidence API returns:

- `transformation_yaml`: the YAML for the selected output's transform version
- `transformation_yamls`: the full package transformation map

The evidence export bundle includes:

- `transformation.yml` for the selected row/output
- `workflow-package/transformations/*.yml` for all package transformations

## Audit Coverage

The full audit currently passes:

```text
411 passed, 1 skipped, 1 xfailed
```

The most relevant tests are:

- `test_true_merge_current_rows_and_lineage_are_by_business_key`
- `test_true_merge_file_b_consumes_only_file_b_not_file_a`
- `test_silver_merge_rebuilds_current_target_but_keeps_silver_history`
- `test_silver_merge_failed_after_silver_does_not_change_current_target`
- `test_silver_business_date_rerun_delete_rebuild_keeps_lineage`
- `test_late_correction_rebuilds_detail_and_aggregate_with_lineage`
- `test_tombstone_removes_row_and_reduces_aggregate_with_lineage`
- `test_multi_source_enrichment_traces_order_and_reference_sources`
- `test_schema_evolution_binds_new_package_version_without_rewriting_old_runs`
- `test_schema_evolution_and_maintenance_keep_historical_packages_auditable`
- `test_dlq_in_silver_merge_then_replay_corrected_row`
- `test_backfill_multiple_business_dates_keeps_visibility_per_date`
- `test_inactive_target_compaction_has_formal_audit_record`
- `test_aggregate_traces_through_detail_to_raw_files`
- `test_package_diagnostics_are_clean_for_bound_workflows`
