# ODS Control Plane Code Package

This package contains the below-API Python control-plane wrapper code.

## Included

- `control/*.py`
  - database connection helper
  - run/file wrappers
  - stage wrappers
  - lineage/output/input wrappers
  - reconciliation wrappers
  - visibility wrappers
  - DLQ wrappers
  - schema contract helpers
  - artifact catalogue helpers
  - workflow package helpers
  - SDK convenience layer
- `control/queries/trace_row.sql`
- `requirements.txt`
- reference docs

## Not Included

- FastAPI code
- dashboard code
- harness/demo workflows
- tests
- database migrations
- generated schema SQL

## Dependency

Install the DB driver:

```powershell
pip install -r requirements.txt
```

The only runtime dependency in this package is:

```text
psycopg[binary]
```

## Connection

The code reads these environment variables:

```text
ODS_CP_HOST
ODS_CP_PORT
ODS_CP_DB
ODS_CP_USER
ODS_CP_PASSWORD
ODS_CP_CONNECT_TIMEOUT
```

Defaults are suitable for the local repo environment:

```text
host=localhost
port=5440
dbname=ods_cp
user=ods
password=ods
```

## Pair With Schema Package

Use this with the matching DB schema package:

```text
ods-control-plane-schema-20260608
```

The schema package creates the tables, views, indexes, and SQL functions. This
code package calls those database objects. It does not create them.

## What Will Work

After the schema is deployed and this package is installed, Python callers can:

- register raw files
- start/finish runs
- start/finish stages
- create output links and input edges
- write output links plus stamped target rows
- reconcile output links/workflows
- activate target visibility
- quarantine and resolve DLQ rows
- write/read workflow packages
- write/read artifact catalogue rows

The API and dashboard still need separate deployment if work wants HTTP or UI
access.
