# Data Lineage — Workflow `ca235281`

> **Full id:** `ca235281-ce24-43a4-a983-d1de243a518b`
> **Note:** `ca235281` is a **`workflow_run_id`** (one execution grouping 4 runs), not a `run_id`. There is no `run_log` row with that id.

| | |
|---|---|
| Domain | `silver_merge` |
| Workflow package | `silver_backed_order_merge` v1.0.0 (active) |
| Business date | `2026-06-04` |
| Business key | `(business_date, order_id)` |
| Runs in workflow | 4 (all `succeeded`) |
| Scenario | Silver-backed business-date merge → current serving slice → customer aggregate |

---

## Stage graph (what feeds what)

```
raw file  file-B-1130.json  (s3://raw/silver_merge/silver_incremental_order_merge/2026-06-04/, 3 rows)
   │  edge: raw_to_curated
   ▼
[1] canonicalization  →  ods.silver_incremental_order_merge      out 54ad2de3  (3 rows)   transform: silver-history-v1
   │  edge: canonical_to_sink   (rebuild reads silver history — 2 input edges, 3+3 rows)
   ▼
[2] sink              →  ods.business_date_order_merge           out 1b8ee9bb  (5 rows)   transform: business-date-merge-v1
   │  edge: detail_to_aggregate
   ▼
[3] aggregation       →  memory://…/business_date_order_summary  out f86c3a80  (4 rows)   transform: business-date-order-summary-v1
   │  edge: canonical_to_sink
   ▼
[4] sink              →  ods.business_date_order_summary         out a1c5931e  (4 rows)   transform: business-date-order-summary-sink-v1
```

Row-count reconciliation is intentional: stage **[2]** rebuilds the *current* `business_date` slice from **silver history** (winner = latest `received_at` per `order_id`), so its 5 output rows come from the full silver history for that date, not only this run's 3 freshly-canonicalized rows.

---

## Attribute transformations

Notation: **target attribute ← source expression**. `payload.*` = business columns; `_ods_*` = provenance stamps written on every target row.

### [1] `silver-history-v1` — raw → `ods.silver_incremental_order_merge`
Process: `write_silver_history` — validate raw order rows and append to durable silver history (append-only, never superseded).

| Target attribute | Source / rule |
|---|---|
| `order_id` | raw `order_id` (string, not null) |
| `customer_id` | raw `customer_id` (string, not null) |
| `amount` | raw `amount` (decimal, must be numeric) |
| `business_date` | file envelope `business_date` (date, not null) |
| `batch` | file envelope `batch` |
| `received_at` | file envelope `received_at` (timestamp, not null) |
| `operation` | carried from raw payload (drives later tombstone rule) |
| `_ods_workflow_run_id` | `ca235281-…` |
| `_ods_lineage_link_id` / `_ods_output_link_id` | `54ad2de3-…` |
| `_ods_source_file_id` | registered `file_catalogue` id for `file-B-1130.json` |

**Validation:** `required_not_null = [order_id, customer_id, business_date, received_at]`; `amount` must be numeric.

### [2] `business-date-merge-v1` — silver → `ods.business_date_order_merge`
Process: `rebuild_business_date_target` — rebuild the current Postgres serving slice for one business date from silver.
**Selection:** scope = one `business_date`; winner = latest `received_at` per `order_id`; tombstone = exclude rows where `operation` ∈ {delete, tombstone} or `is_deleted = true`.
**Merge mode:** `delete_existing_business_date_then_insert_current_rows`, key `[business_date, order_id]`.

| Target attribute | Source expression |
|---|---|
| `payload.order_id` | `silver.order_id` |
| `payload.customer_id` | `silver.customer_id` |
| `payload.amount` | `silver.amount` |
| `payload.business_date` | `silver.business_date` |
| `payload.received_at` | `silver.received_at` |
| `payload.source_batch` | `silver.batch` *(renamed)* |
| `payload.source_silver_output_link_id` | `upstream_silver_output_link_id` *(row-source proof)* |
| `payload.source_file_id` | `upstream_source_file_id` |
| `_ods_workflow_run_id` | `workflow_run_id` |
| `_ods_lineage_link_id` / `_ods_output_link_id` | `output_link_id` (`1b8ee9bb-…`) |

**Visibility:** `ods.target_visibility`, scope `slice`, replacement key `business_date`, supersedes the previous active slice for the same `business_date`.

### [3] `business-date-order-summary-v1` — detail → in-memory aggregate
Process: `aggregate_business_date_orders` — aggregate current order rows by customer for one business date. Output is `memory://silver_merge/business_date_order_summary/2026-06-04/aggregate` (not persisted; feeds stage [4]).
**Group by:** `[business_date, customer_id]`.

| Target attribute | Source expression |
|---|---|
| `business_date` | group key `business_date` |
| `customer_id` | group key `customer_id` |
| `order_count` | `count(order_id)` |
| `total_amount` | `round(sum(amount), 2)` |

### [4] `business-date-order-summary-sink-v1` — aggregate → `ods.business_date_order_summary`
Process: `publish_business_date_order_summary` — publish customer-level aggregate rows into Postgres.
**Merge mode:** `delete_existing_business_date_then_insert_aggregate_rows`, key `[business_date, customer_id]`.

| Target attribute | Source expression |
|---|---|
| `payload.business_date` | `aggregate.business_date` |
| `payload.customer_id` | `aggregate.customer_id` |
| `payload.order_count` | `aggregate.order_count` |
| `payload.total_amount` | `aggregate.total_amount` |
| `_ods_workflow_run_id` | `workflow_run_id` |
| `_ods_lineage_link_id` / `_ods_output_link_id` | `output_link_id` (`a1c5931e-…`) |

**Visibility:** scope `slice`, replacement key `business_date`.

---

## End-to-end attribute provenance

Tracing a published summary attribute back to raw:

```
business_date_order_summary.total_amount
  ← round(sum(amount),2)                          [4] sink   ← [3] aggregation
      over business_date_order_merge.amount        [2] business-date-merge-v1
        ← silver_incremental_order_merge.amount    [1] silver-history-v1
          ← raw order.amount  (file-B-1130.json)
```

`order_count ← count(order_id)`, and `order_id` traces the same path (raw `order_id` → silver → detail). Every persisted row also carries `_ods_output_link_id` and `source_silver_output_link_id`, giving row-level proof back to the exact silver output and raw file.

*Source of truth: `cp.workflow_package_version.canonical_package.transformation_yamls` for `silver_backed_order_merge`, joined to the run/output/input-edge graph for workflow `ca235281-ce24-43a4-a983-d1de243a518b`.*
