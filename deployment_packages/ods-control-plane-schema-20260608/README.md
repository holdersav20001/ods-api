# ODS Control Plane Full Schema Package

This package is a current-state database schema package, not a migration
package.

## Included

- `ods-control-plane-full-schema.sql`
  - schemas
  - enum types
  - sequences
  - tables
  - constraints
  - views
  - SQL functions
  - triggers
  - indexes
- reference docs for direct SQL/function usage
- `MANIFEST.sha256.txt`

## Not Included

- numbered migration files
- API code
- dashboard code
- harness/demo code
- tests

## What This Is For

Use this when work wants a full DB definition to review or deploy as a baseline
schema instead of replaying the repo's migration history.

## Important

This file is best applied to an empty database or empty target schemas. Some
objects use `IF NOT EXISTS`, but constraints and several dependent objects are
intended as a clean baseline, not a repeatable migration.

The database contract will work after this is deployed. The API and dashboard
still need to be deployed separately and pointed at the resulting database.

## Smoke Checks

After applying, run:

```sql
SELECT count(*) FROM pg_namespace WHERE nspname IN ('cp', 'ods');
SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname IN ('cp', 'ods') AND c.relkind IN ('r', 'v');
SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'cp';
SELECT * FROM cp.dashboard_workflows() LIMIT 5;
```
