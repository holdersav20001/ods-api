# File To Postgres Merge Skeleton

This is the compact developer-facing example for a file-to-Postgres merge using
the ODS control plane.

The full production-style demo already exists at:

`harness/customer_transaction_workflow.py`

That harness is the best place to study a complete workflow with refeed,
aggregation, snapshots, and dashboard fixtures. This directory is smaller on
purpose: it shows the minimum shape developers normally need when wiring a new
file-driven merge into ODS.

## Where To Put These Files

Copy the whole directory into the `examples` folder of your ODS repository.

If your work directory is called `ODS`, the final layout should be:

```text
ODS/
  control/
  examples/
    file_to_postgres_merge/
      README.md
      file_to_postgres_merge.py
      config/
        customer_canonical.yml
        transaction_canonical.yml
        customer_transaction_merge.yml
        postgres_sink.yml
```

File-by-file destinations:

- `README.md` goes to `ODS/examples/file_to_postgres_merge/README.md`.
- `file_to_postgres_merge.py` goes to `ODS/examples/file_to_postgres_merge/file_to_postgres_merge.py`.
- `customer_canonical.yml` goes to `ODS/examples/file_to_postgres_merge/config/customer_canonical.yml`.
- `transaction_canonical.yml` goes to `ODS/examples/file_to_postgres_merge/config/transaction_canonical.yml`.
- `customer_transaction_merge.yml` goes to `ODS/examples/file_to_postgres_merge/config/customer_transaction_merge.yml`.
- `postgres_sink.yml` goes to `ODS/examples/file_to_postgres_merge/config/postgres_sink.yml`.

The script expects to live two directories below the repository root because it
imports the existing ODS Python package from `control/`. If you put it somewhere
else, update the `REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]` line
in `file_to_postgres_merge.py`.

## What It Demonstrates

- Registering raw files with `cp.register_file` through `control.runs.register_file`.
- Starting and finalising runs with `cp.start_run` / `cp.patch_run`.
- Starting and finishing stage logs with `cp.start_stage` / `cp.finish_stage`.
- Writing output links and input edges with `cp.write_lineage_link`.
- Writing Postgres target rows with `cp.write_link_then_rows`.
- Reconciling the sink output with `cp.reconcile_sink_link`.
- Activating target visibility with `cp.activate_target_visibility`.

## Workflow Shape

The example follows this order:

```text
raw file
  -> ingest / curated output
  -> canonicalise / canonical output
  -> merge canonical customer + canonical transaction
  -> write merged rows to Postgres
```

In the skeleton, `register_and_ingest(...)` records the `raw_to_curated` output.
That is where a real pipeline would read the raw file, validate it, and write a
curated file.

Canonicalisation happens after that in `canonicalize(...)`. It consumes the
curated output link and records a `curated_to_canonical` output link. The merge
step then consumes the canonical customer and canonical transaction outputs.

The example keeps row data in Python memory to stay small. It records the ODS
control-plane events and lineage exactly where a real file-moving pipeline would
call them.

## Run

From the repository root:

```powershell
python .\examples\file_to_postgres_merge\file_to_postgres_merge.py --reset-target
```

The example creates and writes to:

`ods.dev_customer_transaction_merge`

It does not use the API or dashboard. It talks directly to Postgres through the
same `control/` wrappers used by the rest of the project.

## Files

- `file_to_postgres_merge.py` - one all-in Python skeleton.
- `config/customer_canonical.yml` - example customer canonical contract.
- `config/transaction_canonical.yml` - example transaction canonical contract.
- `config/customer_transaction_merge.yml` - example merge contract.
- `config/postgres_sink.yml` - example sink contract.
