# v2-pvt (MSSql) — PVT-based search engine

Mirror of `redb.Postgres/sql/v2-pvt/`, written in T-SQL.

## Build and deployment

`redb.MSSql.csproj` (target `ConcatenateSql`, items `<SqlPvtBundle>`) concatenates the module twice:

- into `sql/redb_init.sql`, after the core DDL, for a new database;
- alone, sorted by file name, into `sql/v2-pvt/pvt_bundle.sql`, embedded in the assembly and applied on start-up to an
  existing database whose module is missing or older (see Version policy).

Both exclude `pvt_bundle.sql` itself and the smoke tests. `_bundle.ps1` produces the same bundle by hand.

## Files

| Prefix | Purpose |
|---|---|
| `00_module_init.sql` | Precondition checks; drops every function the module owns, `dbo.pvt_module_version()` included. **MUST be first.** |
| `01..09`             | Helpers: field paths, type and structure info, tree traversal, facet and hierarchical conditions, base fields, tree-walk functions, the object-to-JSON materializer (`dbo.get_object_json`). |
| `10..17`             | PVT helpers: field collection, column expressions, pivot body builder, conditions, WHERE walker, ORDER BY, base pushdown, expression classifier. |
| `20_pvt_build_query_sql.sql` | Main orchestrator: builds the inner `_id`-list SQL for `Where + ToList / Count / Exists`. |
| `21..26`             | Aggregate, group-by, window, projection and array group-by builders; `25` notes how props are surfaced on SQL Server. |
| `27_migrate_structure_type.sql` | Atomic data migration when a structure changes its type. |
| `28_migrate_dateonly_db_type.sql` | Migration: `DateOnly` gets db type `DateTimeOffset`, so its values materialise. |
| `29_metadata_cache_sync.sql` | Procedures that sync and warm `_scheme_metadata_cache`, so new structure columns reach existing databases. |
| `30_soft_delete.sql` | Soft-delete procedures (`sp_mark_for_deletion`, `sp_purge_trash`), so their changes reach existing databases. |
| `31_node_permissions_trigger.sql` | Disables `tr_auto_create_node_permissions`, as on PostgreSQL. |
| `32_delete_cascade.sql` | `delete_object_cascade` / `delete_objects_cascade`: delete objects with their descendants in one transaction. |
| `99_module_version.sql` | `dbo.pvt_module_version()`. **Applied last**, so a failed deploy never leaves the new version next to old functions. |
| `99_smoke_*.sql`     | Smoke tests. **Excluded from the embedded bundle**; deploy manually. |

## Version policy

`dbo.pvt_module_version()` returns the module version. On start-up the provider compares it with the version it
requires: equal goes on; a missing or older module gets the embedded bundle under the schema lock, or a
`RedbSchemaOutdatedException` when `AutoApplyDatabaseUpgrades` is off; a newer deployed module is accepted.

## SQL-injection safety

All `pvt_*` builders construct SQL via `QUOTENAME()` for identifiers and
`'''' + REPLACE(@v, '''', '''''') + ''''` for literals. **No user value
is ever concatenated raw.**

## Notes

- Reference for T-SQL form/syntax: `redb.MSSql.Pro/Query/PivotSqlGenerator.cs`
  and `ProSqlBuilder.cs`.
- Reference for algorithm: `redb.Postgres/sql/v2-pvt/*.sql`.
