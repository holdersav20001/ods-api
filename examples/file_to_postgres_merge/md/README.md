# Transfer-Friendly Python File

Some environments block files with a `.py` extension. This folder contains the
same Python example with an `.md` extension so it can be sent as a document.

## File In This Folder

- `file_to_postgres_merge.md`

This is the same code as:

`examples/file_to_postgres_merge/file_to_postgres_merge.py`

The `control/` subfolder contains transfer-friendly copies of the helper Python
modules used by the example.

## Where To Put It

In the work ODS repository, put the file here first:

```text
ODS/
  examples/
    file_to_postgres_merge/
      file_to_postgres_merge.md
```

Then rename it from:

```text
file_to_postgres_merge.md
```

to:

```text
file_to_postgres_merge.py
```

The final working location should be:

```text
ODS/examples/file_to_postgres_merge/file_to_postgres_merge.py
```

## Required Companion Files

The Python file expects these YAML files to exist beside it in `config/`.

If YAML files can be sent directly, place them here:

```text
ODS/examples/file_to_postgres_merge/config/customer_canonical.yml
ODS/examples/file_to_postgres_merge/config/transaction_canonical.yml
ODS/examples/file_to_postgres_merge/config/customer_transaction_merge.yml
ODS/examples/file_to_postgres_merge/config/postgres_sink.yml
```

If you need to send them as `.md` files instead, use the copies in this folder
and rename them after placing them:

```text
examples/file_to_postgres_merge/md/config/customer_canonical.md
  -> ODS/examples/file_to_postgres_merge/config/customer_canonical.yml

examples/file_to_postgres_merge/md/config/transaction_canonical.md
  -> ODS/examples/file_to_postgres_merge/config/transaction_canonical.yml

examples/file_to_postgres_merge/md/config/customer_transaction_merge.md
  -> ODS/examples/file_to_postgres_merge/config/customer_transaction_merge.yml

examples/file_to_postgres_merge/md/config/postgres_sink.md
  -> ODS/examples/file_to_postgres_merge/config/postgres_sink.yml
```

## Helper Python Functions

The skeleton imports these helper modules:

```python
from control import lineage, recon, runs, stages, visibility
from control.db import connect
```

If the work ODS repository already has these files in `ODS/control/`, use the
existing work versions unless you are deliberately updating them.

If the work ODS repository does not have them, send the `.md` files from this
folder one at a time and rename them after placing them:

```text
examples/file_to_postgres_merge/md/control/__init__.md
  -> ODS/control/__init__.py

examples/file_to_postgres_merge/md/control/db.md
  -> ODS/control/db.py

examples/file_to_postgres_merge/md/control/artifacts.md
  -> ODS/control/artifacts.py

examples/file_to_postgres_merge/md/control/lineage.md
  -> ODS/control/lineage.py

examples/file_to_postgres_merge/md/control/recon.md
  -> ODS/control/recon.py

examples/file_to_postgres_merge/md/control/runs.md
  -> ODS/control/runs.py

examples/file_to_postgres_merge/md/control/stages.md
  -> ODS/control/stages.py

examples/file_to_postgres_merge/md/control/visibility.md
  -> ODS/control/visibility.py
```

Those helper files sit below the API layer. They call the database functions in
schema `cp`, for example `cp.start_run`, `cp.write_lineage_link`,
`cp.write_link_then_rows`, and `cp.activate_target_visibility`.

## Workflow Shape

The example follows this order:

```text
raw file
  -> ingest / curated output
  -> canonicalise / canonical output
  -> merge canonical customer + canonical transaction
  -> write merged rows to Postgres
```

`register_and_ingest(...)` records the `raw_to_curated` output. In a real
pipeline, that is where the job would read the raw file, validate it, and write
the curated file.

`canonicalize(...)` happens after curated. It consumes the curated output link
and records a `curated_to_canonical` output link.

`merge_customer_transaction(...)` then consumes the canonical customer and
canonical transaction outputs.

## Run From ODS Root

After renaming the file back to `.py`, run:

```powershell
python .\examples\file_to_postgres_merge\file_to_postgres_merge.py --reset-target
```
