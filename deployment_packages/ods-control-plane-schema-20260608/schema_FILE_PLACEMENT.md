# File Placement Guide

Use this guide when sending or recreating the schema package one file at a
time.

Create this folder on the receiving side:

```text
ods-control-plane-schema-20260608/
```

Then place each file at the exact relative path shown below.

| File To Send | Destination Path |
|---|---|
| `README.md` | `ods-control-plane-schema-20260608/README.md` |
| `FILE_PLACEMENT.md` | `ods-control-plane-schema-20260608/FILE_PLACEMENT.md` |
| `MANIFEST.sha256.txt` | `ods-control-plane-schema-20260608/MANIFEST.sha256.txt` |
| `ods-control-plane-full-schema.sql` | `ods-control-plane-schema-20260608/ods-control-plane-full-schema.sql` |
| `control-functions-usage.md` | `ods-control-plane-schema-20260608/docs/reference/control-functions-usage.md` |
| `control-plane-write-contract.md` | `ods-control-plane-schema-20260608/docs/reference/control-plane-write-contract.md` |
| `dashboard-db-functions.md` | `ods-control-plane-schema-20260608/docs/reference/dashboard-db-functions.md` |
| `production-control-plane-contract.md` | `ods-control-plane-schema-20260608/docs/reference/production-control-plane-contract.md` |
| `support-runbook.md` | `ods-control-plane-schema-20260608/docs/reference/support-runbook.md` |

## Apply

The SQL file is a current-state baseline schema, not a migration sequence. It is
best applied to an empty database or empty target schemas.

```sql
\i ods-control-plane-full-schema.sql
```

If the receiving team uses a release tool, give them
`ods-control-plane-full-schema.sql` as the schema baseline file.

## Pairing

Pair this schema package with:

```text
ods-control-plane-code-20260608/
```

The schema package creates the database objects. The code package calls those
objects.
