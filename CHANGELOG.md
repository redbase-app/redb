# Changelog

All notable changes to RedBase will be documented in this file.
This changelog covers the **NuGet-published packages** only:

| Package | Edition |
|---------|---------|
| `redb.Core` | Free |
| `redb.Postgres` | Free |
| `redb.MSSql` | Free |
| `redb.SQLite` | Free |
| `redb.Export` | Free |
| `redb.Core.Pro` | Pro |
| `redb.Postgres.Pro` | Pro |
| `redb.MSSql.Pro` | Pro |
| `redb.SQLite.Pro` | Pro |
| `redb.Licensing` | Pro |
| `redb.CLI` | Tool |
| `redb.Templates` | Tool |

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

Pending changes live in `changelog/unreleased/` until the release; `pwsh scripts/changelog.ps1 -Preview` shows them.

## [4.8.2] — 2026-12-24

### Security

- **Microsoft dependencies move to the December 2026 servicing line (10.0.16 / 11.0.1).** Microsoft.Extensions.*, Microsoft.Data.Sqlite, EF Core, System.Security.Cryptography.Xml / Pkcs and the ASP.NET Core packages are referenced at 10.0.16 (11.0.1 on .NET 11), and Microsoft.Bcl.Cryptography, which SqlClient brings at 10.0.2, is pinned to the patched line (GHSA-jhxf-6qff-p2jg). The project templates name the same versions. Nothing to change in your code.

### Fixed

- **A ChangeTracking save of an unchanged object no longer leaves a wrong hash when another save of it commits at the same
  moment.** The save took the object as unchanged and kept the other save's values, but wrote its own older hash. The
  props cache and later saves could then trust that hash. Nothing is required. An object hit before the update fixes itself at its next save. Packages: `redb.Core`, `redb.Postgres`, `redb.MSSql`, `redb.SQLite`, `redb.Postgres.Pro`, `redb.MSSql.Pro`, `redb.SQLite.Pro`.
- **The index check names the script for three old `_objects` indexes that still carry `_date_modify`.** Databases created
  before that column left them see these three as defined otherwise at every start; the finding now points at
  `sql/maintenance/rebuild_objects_indexes_without_date_modify.sql`, which the provider packages now ship. Run it once per database. Packages: `redb.Core`, `redb.Postgres`, `redb.MSSql`, `redb.SQLite`. Upgrade: [UPGRADING.md](UPGRADING.md#three-_objects-indexes-with-_date_modify-rebuild-them-once).
- **Saving a stored object as a `RedbObject` without Props no longer deletes its values.** A process that loads an object
  without its class and saves it back (a rename, a move) writes the header only; the values and their keys stay. Packages: `redb.Core`, `redb.Core.Pro`.
- **A changed list of list items is saved under ChangeTracking, and a unique list of list items keys its items.** The
  hash of such a list was zeros whatever it held, so ChangeTracking skipped a list whose items changed and every
  non-empty `[RedbUnique]` list claimed one key; the hash now follows the items. Packages: `redb.Core`, `redb.Core.Pro`.
- **A dictionary entry with an empty string as its key is loaded, and a change of its value is saved**: it was saved but
  left out of the loaded object, and a save with change tracking did not write its new value. Packages: `redb.Core`, `redb.Core.Pro`.
- **`array.Contains(p.Field)` over an array of a nullable type works on .NET 10**: C# 14 compiles `long?[] ids;
  ids.Contains(p.Tag)` to the span overload with a comparer, which the filter refused with "Method
  MemoryExtensions.Contains is not supported"; it is now the same `IN` as before. A comparer passed explicitly is still refused. Packages: `redb.Core`.
- **A value on the left of `>`, `>=`, `<`, `<=` returned the opposite set.** `5 > p.Age` was run as `p.Age > 5` for a
  number or date field, with or without `?` (`int`, `int?`, `decimal?`, `DateTime?`, `DateTimeOffset?`, ...). Check your
  filters written as `value > field`: they return the right objects now. Packages: `redb.Core`.
- **`AddNewObjectsAsync` writes the object key (`ValueUnique`).** The objects it added were stored without the key, so
  they were not found by it and a second object with the same key was not refused. Objects added before keep no key:
  load each one, set `ValueUnique` and save it; a duplicate key is refused at that save. Packages: `redb.Core`.
- **`>`, `>=`, `<`, `<=` against a variable that holds `null` find nothing, as in C#.** Before, such a filter found every
  object with a value for the field, and its negation every object without one; now the negation finds nothing either,
  as for a field without a value. Packages: `redb.Core`.
- **A list read by name, renamed and saved is no longer found by its old name.** `GetListByNameAsync` with the old
  name kept returning the renamed list from the cache until the cache entry expired. Packages: `redb.Core`.
- **`WhereLevel(level => ...)` no longer turns a condition it cannot read into "level 0".** A variable (`level >= min`),
  a value on the left (`2 <= level`) and a range joined by `&&` now filter by the levels they name. `!=`, `||` and other
  conditions throw `NotSupportedException` instead of returning the start node alone. Packages: `redb.Core`.
- The index check and repair (`redb indexes check|repair`, `CheckBaseIndexesAsync`, `RepairBaseIndexesAsync`) on a
  database whose schema is behind this version stop with `RedbSchemaOutdatedException` that says how to upgrade it,
  instead of a raw engine error about a missing column; they change nothing. Packages: `redb.Core`, `redb.Postgres`, `redb.MSSql`, `redb.SQLite`.
- A database upgraded from 3.x no longer warns about the user configuration scheme at every start: its sync deletes the
  field the class lost in 4.0 (EnableLazyLoadingForProps). A node still on 4.8.0 or 4.8.1 next to an upgraded one logs at
  its start that it should be upgraded, and changes nothing. Packages: `redb.Core`.
- **`Contains`, `Any()` and `Length` of a list inside a dictionary entry work on every engine.** A filter such as
  `e.History["2024"].Projects.Contains(x)` failed with a database error on PostgreSQL, found nothing on SQL Server and
  matched the list under any key on SQLite; `Any()` and `Length` failed on PostgreSQL and found no object elsewhere. Packages: `redb.Core.Pro`, `redb.Postgres.Pro`, `redb.MSSql.Pro`, `redb.SQLite.Pro`.
- **A data migration with `When(...)` is refused instead of changing every object.** The condition was never applied:
  `builder.Property(p => p.X).When(...)` with `DefaultValue`, `Transform` or `ComputedFrom` rewrote the field on every
  object of the scheme. A migration with `When` that has not run yet now throws before anything is written, a dry run
  included; drop `When` (`DefaultValue` writes only empty values), use `??` in the expression, or change the objects in
  your own code. A migration that already ran is not refused. Packages: `redb.Core.Pro`.
- **`redb import --clean` on PostgreSQL deleted the rows of your own tables** that have a foreign key to a redb table, and of
  the tables that reference those. The import now stops before it changes anything and names the table and the key: drop
  the key, import, create it again. Packages: `redb.Export`, `redb.CLI`. Upgrade: [UPGRADING.md](UPGRADING.md#an-import-with---clean-does-not-empty-the-tables-of-others).
- **A list read by id, by name or with all lists carries its `Alias`.** The alias was written but never read back:
  `GetListAsync`, `GetListByNameAsync` and `GetAllListsAsync` returned it as null, so a list read and saved again had
  its alias erased. Set the alias again on lists saved that way. Packages: `redb.Postgres`, `redb.MSSql`, `redb.SQLite`.
- **Services saving a new type at the same moment no longer fail on the unique keys of `_schemes` or `_structures`.** With
  Pro, a save that creates the scheme of its type (`AutoSyncSchemesOnSave`, `SaveByUniqueAsync`, a plain `RedbObject`) now
  takes the schema lock like a start-up sync; before, all but one of the racing services failed. Nothing to change. Packages: `redb.Postgres.Pro`, `redb.MSSql.Pro`, `redb.SQLite.Pro`.
- **A `Contains` filter over a list of doubles, decimals or dates finds every listed value on SQLite.** Some values were
  read one unit in the last place off and their objects were missed. A NaN in such a list is refused with
  `NotSupportedException`, as SQLite refuses it in a parameter. Packages: `redb.SQLite`, `redb.SQLite.Pro`.
- **The README examples resolve `IRedbService` from a scope.** They took it from the host's root provider
  (`app.Services.GetRequiredService<IRedbService>()`), which fails in the Development environment: the service is
  scoped. The examples now open a scope (`app.Services.CreateAsyncScope()`) and resolve the service from
  `scope.ServiceProvider` — in `README.md`, `README-PRO.md`, `src/redb.Core/README.md` and
  `src/redb.SQLite.Pro/README.md`, whose `RedbBootstrap` takes an `IServiceScopeFactory`. Code that already resolves
  from a scope needs no change.

## [4.8.1] — 2026-12-09

### Security

- **`ValidateUserAsync` hardened.** A legacy salted SHA256 password hash is rewritten as bcrypt on the first successful
  login, every refused login costs the same as a wrong password, and a database error during the check is logged as an
  error (the login is still refused). Nothing to do; a custom `ISqlDialect` without the new password statement keeps the old hash. Packages: `redb.Core`, `redb.Postgres`, `redb.MSSql`, `redb.SQLite`.

### Added

- **`BulkInsertTimeout` sets how long one bulk load of a save may run.** On SQL Server the `SqlBulkCopy` of
  `AddNewObjectsAsync` and the batch save stopped after a fixed 30 seconds that the connection string could not change;
  set the option on a busy server (`TimeSpan.Zero` for no limit). It also sets the PostgreSQL `COPY`; unset, nothing changes. Packages: `redb.Core`, `redb.MSSql`, `redb.Postgres`.
- **Your own SQL command in redb's transaction, on redb's connection.** `IRedbConnection.LeaseAsync` lends the connection
  redb works on, with the transaction your command must use and a `CreateCommand()` bound to it, so a command of yours and
  a redb save commit together without a second connection (no distributed transaction, no SQLite lock wait). The rules for
  the holder are in the README section "Your own SQL in redb's transaction". Packages: `redb.Core`, `redb.Postgres`, `redb.MSSql`, `redb.SQLite`.
- **A `.redb` dump names the schema version of the database it came from.** The header gains `source_schema`: the redb
  module version on PostgreSQL and SQL Server, the file schema version on SQLite. The format version stays `1.0`;
  the import does not require the property, so dumps written before it import as they did. Packages: `redb.Export`, `redb.CLI`.

### Changed

- **A class instance saved into an `object` property, an `object` dictionary value or an `object` list item is now
  warned about in the log.** Its fields were never stored there (only its text or an empty element); the save still
  succeeds as before. To store the fields, declare the property or the collection element with the class type. Packages: `redb.Core`.
- **SQL Server Pro: a page in id order under a `Contains` on an array of text stops when it is full.** With the query
  planner on, such a page first reads a bounded number of the array's values in object order and runs as before only
  when they do not fill it: on 100 000 objects, two wide values went from 114-228 ms to about 31 ms, a page that is not
  filled that way pays 3-7 ms more. Answers do not change. Packages: `redb.MSSql.Pro`.
- **SQL Server Pro: `WhereHasAncestor` with a `maxDepth` above 1 walks down from the matching ancestors.** On a tree
  query with no root, parents, depth limit or other tree filter of its own, the descendants down to `maxDepth` are read in
  the statement that reads the page, as without `maxDepth` and with `maxDepth` 1 already; the statement that listed them
  and the query that took their ids back as parameters are gone. Answers do not change. Packages: `redb.MSSql.Pro`.
- **SQL Server Pro: `WhereHasDescendant` reads in one round trip.** On a tree query with no root, parents or other tree
  filter of its own, in either planner mode, the objects above the matching descendants are found in the batch of the
  statement that reads the nodes, instead of a statement of their own whose ids came back as one parameter each. Answers
  do not change. Packages: `redb.MSSql.Pro`.

### Deprecated

- **Per-user configuration is deprecated.** `IUserConfigurationService`, `UserConfigurationService`,
  `UserConfigurationProps`, `EffectiveUserConfiguration`, `DefaultUserConfigurationInitializer` and the configuration
  get/set methods of `IUserProvider` and `IRoleProvider` now carry `[Obsolete]`. These settings never affected saving,
  loading or caches, so nobody loses behaviour; the types stay, and are registered and synced as before, until the next
  major version removes them. Packages: `redb.Core`.

### Fixed

- **A filter `p.Kind == MyEnum.Value` or `!=` on an enum field works.** On a nullable or non-nullable enum, with a
  constant or a variable, it failed with "At least one side of comparison must be a property access"; it now returns the
  objects whose stored name matches, as `Contains` over enum values already did. Packages: `redb.Core`.
- **ChangeTracking no longer drops a change whose values hash like the old ones.** Under ChangeTracking a save was skipped
  as unchanged when the new values joined into the same hash text as the stored ones, for example `"x|y"` and `""`
  changed to `"x"` and `"y|"`, `["a,b"]` to `["a", "b"]`, `null` to `""` or `"null"`, or a dictionary key of a class without
  `ToString()` changed; the change was lost. Such objects get a new hash and are rewritten once on their next save. Packages: `redb.Core`. Upgrade: [UPGRADING.md](UPGRADING.md#object-hashes-of-some-values-change-re-save-subtree-unique-keys).
- **A failed `AddNewObjectsAsync` no longer leaves objects without values.** Outside a transaction of your own, the object
  rows and their values now go in as one unit: when the values fail (for example on a `[RedbUnique]` key), no object of
  the call stays behind. Inside your own transaction nothing changes: your rollback undoes the call as before. Packages: `redb.Core`.
- **A create after a restore into a running application no longer replaces a restored object.** An application that
  kept running while its database was restored or imported could hand out ids it had reserved before, and a save of a
  new object then updated the restored object with that id. Creates now fail once with an `InvalidOperationException`
  that names the cause, the reserved ids are reset and the next save takes fresh ones. Restart applications after an
  import or restore; `redb import --help` says so too. Packages: `redb.Core`, `redb.CLI`.
- **Creating objects after another node changed the scheme checks the scheme too.** `SaveAsync` of new objects only and
  `AddNewObjectsAsync` now read the changed scheme and write by it, where they failed on a removed field or wrote a changed
  type to its old column. The version rule now applies to creates as well: a class older than the scheme's version gets
  `RedbPropsClassOlderException` on a create, as it already did on an update; upgrade the class on every node. Packages: `redb.Core`.
- **A changed dictionary key type is checked against the stored keys.** The sync used to change the key type and leave
  the keys as they were, so a key that does not read as the new type (`"abc"` for `int`) failed every later load of the
  object. Such a change is now refused with `RedbTypeMigrationException`, which names the keys; keys are not converted. Packages: `redb.Core`.
- **A property with a collection redb does not store is refused at start, with the property named.**
  `List<List<T>>`, `T[][]`, `List<T[]>`, a list or array of dictionaries, a dictionary of lists or of dictionaries and
  `T[,]` throw `RedbNestedCollectionException`; `HashSet<T>`, `ISet<T>`, `ObservableCollection<T>`, `Queue<T>`,
  `Stack<T>`, `IReadOnlyList<T>`, `SortedDictionary<K, V>`, `IReadOnlyDictionary<K, V>` and other collection types
  throw `RedbUnsupportedCollectionException`, which lists the supported ones. They were stored as the name of their type
  and the object could not be loaded; a save against a scheme synced earlier now refuses before writing. Packages: `redb.Core`. Upgrade: [UPGRADING.md](UPGRADING.md#collections-redb-does-not-store-are-refused).
- **A Props class with an indexer can be saved.** The save of such a class, or of a class holding one in a nested
  property, failed with `TargetParameterCountException`. It now saves the properties; the indexer is not a field and is
  not stored, as the scheme sync already treated it. Packages: `redb.Core`.
- **A save of props that hold a reference cycle no longer crashes the process.** A nested class that refers back to an
  object above it (for example a `Parent` property) made the object hash recurse until the stack overflowed. The save now
  stops with an `InvalidOperationException` naming the type and writes nothing; mark the back-reference `[RedbIgnore]` or
  link such objects as `RedbObject` references. One instance used twice without a cycle hashes as before. Packages: `redb.Core`.
- **A save after another node changed the scheme no longer fails.** With several processes on one database, once one of
  them renamed or removed a field of a scheme, another process that had already saved objects of that scheme failed every
  further save of them (a unique or foreign key violation) until it restarted, and after a type change it wrote the old
  column. The save now reads the changed scheme and writes by it. Nothing to do after the upgrade. Packages: `redb.Core`.
- **A save under the id of an object of another scheme is refused.** Saving a `RedbObject<A>` with the id of a stored
  object of another class, or of an object in the trash, deleted that object's values and wrote the values of `A` into it.
  The save now throws `RedbSchemeMismatchException` and writes nothing. Packages: `redb.Core`.
- **On SQL Server a dictionary key longer than 430 characters is refused with a clear error before the save writes.**
  It used to fail with a database truncation error in the middle of the save; now `RedbDictionaryKeyTooLongException`
  names the property, the key length and the limit. PostgreSQL and SQLite keep accepting keys of any length. Packages: `redb.Core`, `redb.MSSql`.
- **On SQL Server a save that the server aborts now fails with the server's error.** A command timeout or a deadlock
  used to surface as `InvalidOperationException: This SqlTransaction has completed`, and a deadlocked save was not
  retried; now the `SqlException` (-2, 1205) comes through and deadlocks are retried. The rollback error is in `Data["redb:RollbackFailure"]`. Packages: `redb.Core`, `redb.MSSql`.
- **A property changed between `TimeSpan`/`TimeOnly` and a date no longer converts its values into nonsense.** The sync
  read the stored ticks as Unix seconds (one hour became a date in the year 3110) and a date as ticks (a few minutes),
  and reported success. With stored values this change is now refused with `RedbTypeMigrationException` and nothing
  changes; `long`/`int` to a date and back still converts as Unix seconds. Packages: `redb.Core`.
- **A dictionary key keeps every part of a value tuple in it.** A tuple key of eight or more fields lost the fields after
  the seventh, and a value tuple inside a key (a field of a tuple key, an item of a `Tuple<>`, a property of a key class)
  was lost whole, so keys differing only there collided. Lost parts already stored cannot be restored; such an entry is
  written once more under its full key on its next save. Packages: `redb.Core`. Upgrade: [UPGRADING.md](UPGRADING.md#dictionary-keys-that-hold-a-valuetuple).
- **`MinAsync` and `MaxAsync` over a date field return the stored value on PostgreSQL and SQL Server.** Over a
  `DateTime`, `DateTimeOffset` or `DateOnly` field they returned null or failed with an `InvalidCastException`,
  depending on the provider, although the objects had values. Nothing to do; SQLite and `TimeSpan`/`TimeOnly` were not affected. Packages: `redb.Core`.
- **Pro data migrations: `DefaultValue` and `Transform` run, values are written as a save writes them, and `ComputedFrom`
  releases the replaced unique key.** Since 4.0.0 `.DefaultValue(...)` and `.Transform(...)` failed on every database
  and were not recorded, so they run at the next `MigrateAsync`; every value kind, in any culture, and a captured
  variable in a `ComputedFrom` lambda now work. On SQL Server a `ComputedFrom` text constant stored characters outside
  the code page as `?`: set such values again. For a `ComputedFrom` onto a `[RedbUnique]` property already applied,
  `RecomputeUniqueAsync` rebuilds the keys. Packages: `redb.Core.Pro`.
- **Pro loads a list declared as `IList<T>`, `ICollection<T>` or `IEnumerable<T>`.** With an `int`, `short`, `byte`,
  `float` or nullable element, a class element or an empty list the load threw "cannot be converted to IList<...>", and a
  list of `RedbObject<T>` behind such an interface came back null. The rows were stored correctly; they now read back as
  with `List<T>`, as the free providers already did. Packages: `redb.Core.Pro`.
- **A Pro data migration that fails no longer leaves its values changed.** A migration that failed after it had changed
  the values (for example while recording itself in the migration history) counted as not applied, and the next run
  applied its computation a second time. A migration's value change and its history row are now one unit: a failed
  migration changes nothing, inside a caller's transaction too, which stays usable. Packages: `redb.Core.Pro`.
- **After a Pro data migration the props cache no longer serves the values from before it.** A process that had an
  object in its cache kept returning the old values, because the migration left the object's stored hash as it was.
  A migration now clears that hash for the objects it may have changed (they are read from the database until their next
  save) and drops the migrating process's cached objects of the type. With `SkipHashValidationOnCacheCheck = true` other
  processes do not check the hash and keep serving their cached values until they restart. Packages: `redb.Core.Pro`, `redb.Postgres.Pro`, `redb.MSSql.Pro`, `redb.SQLite.Pro`.
- **A Pro migration `Transform` with arithmetic on its value no longer overwrites or fails.** The value was left out of
  the SQL: `Transform(v => v + 1)` wrote 1 into every value of the property and reported success, other operators
  (`v * 2`, `100 - v`) failed. If you ran such a `Transform` on an earlier version, check that property's data. A `??`
  inside a larger expression no longer drops what came before it, and an expression the migration cannot translate
  (a negation, a nested property, a conditional) is now refused instead of being written without that part. Packages: `redb.Core.Pro`.
- **Pro migrations: a save after a migration of a field inside a nested class keeps the saved value.** After a
  migration that changed such a field (`Property("Details.Qty")`), a save of an object loaded before the migration could
  keep the migrated value instead of the saved one. Nothing to do; a dialect from another package that does not
  implement the new `ISqlDialectPro.Migration_ResetAncestorNodeHashes` refuses such a migration. Packages: `redb.Core.Pro`, `redb.Postgres.Pro`, `redb.MSSql.Pro`, `redb.SQLite.Pro`.
- **A database moved by export and import keeps its data migration history.** After an import, the data migrations
  (redb Pro) of the source could be applied again on the next start; the dump now carries their history. Dumps made by an
  earlier version do not: export the source again, or check which migrations the data has before running them. Packages: `redb.Export`, `redb.CLI`.
- **`redb init` on SQL Server names a half-created schema.** When the creation script failed in the middle, the database
  kept part of the schema, and running `redb init` again advised an upgrade, which cannot complete it. It now says the
  schema is incomplete and that the database has to be dropped and created before `redb init` runs again. Packages: `redb.Export`, `redb.CLI`.
- **`redb export` and `redb flat` no longer stall on large values from SQL Server.** Reading a byte array or a long text
  of megabytes took time that grew with the square of its size: 10 MB about 1.7 s, 50 MB about 41 s per value. The
  SQL Server readers now run in sequential mode and take such values in a fraction of a second. Nothing to do. Packages: `redb.Export`, `redb.CLI`.
- **On SQL Server `RollbackAsync` of your own transaction no longer throws after the server aborted it** (timeout,
  deadlock): it used to throw `This SqlTransaction has completed` from your catch block and hide the real error. A
  rollback after your own commit or rollback still throws. Packages: `redb.MSSql`.
- **SQL Server: a trash container under an object that is soft-deleted later is still purged on its own.** A container made
  with `trashParentId` stayed under its parent when that parent (or an object above it) went to the trash, and was
  removed with it past the live-reference check, or made that purge fail. The soft delete now moves such containers to
  the root, so each is scanned, listed and purged as before. Packages: `redb.MSSql`.
- **SQL Server: a trash container created under a parent is purged by the background deletion service.** A container from
  `SoftDeleteAsync(ids, trashParentId)` or `IBackgroundDeletionService.DeleteAsync` with a parent stayed pending for
  ever and `GetUserActiveDeletionsAsync` did not list it. Both now find every container, with a parent or without one. A
  trash parent that is itself in the trash is refused with an `ArgumentException`; it made a container nobody purged. Packages: `redb.MSSql`, `redb.Core`.
- **`RepairBaseIndexesAsync` on SQL Server and PostgreSQL lists duplicate rows instead of failing.** When rows in
  `_values` broke one of the one-value-per-place unique indexes, the repair ran `CREATE UNIQUE INDEX` into them and threw.
  Now it leaves that index unbuilt, names it in `NotBuilt` and `Reason`, and lists the places in `Duplicates`, as on
  SQLite. Nothing is deleted. Nothing to do; remove the listed copies and repair again. Packages: `redb.MSSql`, `redb.Postgres`.
- **Large values read asynchronously from SQL Server no longer take seconds to minutes.** A byte array or a long text of
  megabytes (in `LoadAsync`, a query, or a grouping result) took time that grew with the square of its size: 10 MB about
  1.7 s and 50 MB about 41 s. It is now read sequentially, about as fast as a synchronous read. Nothing to do. Packages: `redb.MSSql`, `redb.MSSql.Pro`.
- **SQL Server Pro: tree queries read more than 100 levels down.** A tree query under one root or parent with the query
  planner off, and `WhereHasAncestor` with a root, parents or another tree filter beside it in either planner mode, failed
  with "The maximum recursion 100 has been exhausted" when their depth limit reached past 100 levels; they now read down
  to the limit. Packages: `redb.MSSql.Pro`.
- **SQL Server Pro: `GroupBy` over a whole list or dictionary field groups by the whole collection, and `g.Key` is the
  collection.** The key was empty in a flat query and one arbitrary element of it in a tree, so objects with different lists shared a group, and
  reading `g.Key` as the collection threw. The key is now the one `OrderBy` and `DistinctBy` read: the list in index
  order, a dictionary as its entries in key order, so dictionaries with equal values under different keys are different
  groups. `g.Key` reads back as `List<T>`, `T[]` or `Dictionary<K,V>`, also inside an anonymous key. An empty list and a
  missing one are different groups. Flat, tree and with a window over the groups. Packages: `redb.MSSql.Pro`.
- **SQL Server Pro: `OrderBy` and `DistinctBy` over a whole list or dictionary field read the whole field.** With no
  filter that needs the pivot, the sort read one row of the field that holds no value and the objects came back in id
  order; the streams form of `DistinctBy` compared one arbitrary element. Both now read the field as one key, its JSON text:
  a list as an array in index order, a dictionary as an object of its entries in key order. Lists sort by that text, so
  `[10]` comes before `[9]`. Packages: `redb.MSSql.Pro`.
- **SQL Server Pro: `DistinctBy` over a whole list field reads the list in its own order.** The list was joined into one
  key in whatever order the query plan read its elements, so two equal lists could count as different keys, and a sort by
  that key could change between runs. The elements are now joined by their index, the entries of a dictionary by their
  key. Packages: `redb.MSSql.Pro`.
- **PostgreSQL 15 is the lowest supported server, as it always had to be.** The schema has used `NULLS NOT DISTINCT`
  since before 4.0, so creating it on PostgreSQL 14 failed with a syntax error; the README said 14+. Now the service and
  `redb init` refuse an older server first, naming the version found and the one required. Packages: `redb.Postgres`, `redb.Export`.
- **PostgreSQL: the `StringCollation` index is repaired after an interrupted build when the collation name is long.** With a
  collation name over 36 characters the index stayed invalid and every start logged it as built; now the leftover is dropped and the index is built again. Packages: `redb.Postgres`.
- **PostgreSQL: a trash container under an object that is soft-deleted later is still purged on its own.** A container made
  with `trashParentId` stayed under its parent when that parent (or an object above it) went to the trash, and was
  removed with it past the live-reference check, or made that purge fail. The soft delete now moves such containers to
  the root, so each is scanned, listed and purged as before. Packages: `redb.Postgres`.
- **PostgreSQL: a trash container created under a parent is purged by the background deletion service.** A container from
  `SoftDeleteAsync(ids, trashParentId)` or `IBackgroundDeletionService.DeleteAsync` with a parent stayed pending for
  ever and `GetUserActiveDeletionsAsync` did not list it. Both now find every container, with a parent or without one. A
  trash parent that is itself in the trash is refused with an `ArgumentException`; it made a container nobody purged. Packages: `redb.Postgres`, `redb.Core`.
- **PostgreSQL Pro: `GroupBy` over a whole list or dictionary field groups by the whole collection, and `g.Key` is the
  collection.** The key was empty in a flat query and its elements in no set order in a tree, so objects with different lists shared a group, and
  reading `g.Key` as the collection threw. The key is now the one `OrderBy` and `DistinctBy` read: the list in index
  order, a dictionary as its entries in key order, so dictionaries with equal values under different keys are different
  groups. `g.Key` reads back as `List<T>`, `T[]` or `Dictionary<K,V>`, also inside an anonymous key. An empty list and a
  missing one are different groups. Flat, tree and with a window over the groups. Packages: `redb.Postgres.Pro`.
- **PostgreSQL Pro: `OrderBy` and `DistinctBy` over a whole list or dictionary field read the whole field in a fixed
  order.** With no filter that needs the pivot, the sort read one arbitrary element of the field; the pivot joined the
  elements in the order the query plan read them, so equal lists could count as different keys. The field is now one key
  on every path, its JSON text: a list as an array in index order, a dictionary as an object of its entries in key order.
  A list sorts by that text as on SQLite and SQL Server, so `[10]` comes before `[9]`, no longer by its elements. Packages: `redb.Postgres.Pro`.
- **SQLite: one value per place is enforced by unique indexes, as on PostgreSQL and SQL Server.** New files get the three
  `UIX__values__structure_object*` indexes; an existing file is named by the index check at start-up, and `redb indexes
  repair` / `RepairBaseIndexesAsync` builds them. A place that already holds two rows is listed in the new
  `RedbIndexRepairResult.Duplicates` and its index is left unbuilt; nothing is deleted. Packages: `redb.SQLite`, `redb.Core`. Upgrade: [UPGRADING.md](UPGRADING.md#sqlite-run-the-index-repair-once-after-the-upgrade).
- **A SQLite file whose creation fails is no longer left half created.** An error in the middle of the creation script
  was not reported: the file kept the tables before it, was stamped as current, and later failed far from the cause (a
  foreign key error at the first scheme sync). The error is now reported and the whole creation is rolled back, so the
  next start creates the file from the beginning. A file left half created by an earlier version: delete it and start again. Packages: `redb.SQLite`, `redb.SQLite.Pro`.
- **SQLite: a trash container under an object that is soft-deleted later is still purged on its own.** A container made
  with `trashParentId` stayed under its parent when that parent (or an object above it) went to the trash, and was
  removed with it past the live-reference check, or made that purge fail. The soft delete now moves such containers to
  the root, so each is scanned, listed and purged as before. Packages: `redb.SQLite`.
- **SQLite: a trash container created under a parent is purged by the background deletion service.** A container from
  `SoftDeleteAsync(ids, trashParentId)` or `IBackgroundDeletionService.DeleteAsync` with a parent stayed pending for
  ever and `GetUserActiveDeletionsAsync` did not list it. Both now find every container, with a parent or without one. A
  trash parent that is itself in the trash is refused with an `ArgumentException`; it made a container nobody purged. Packages: `redb.SQLite`, `redb.Core`.
- **SQLite Pro reads the JSON of an object without a manual extension path.** `LoadJsonAsync`, and the load of a linked
  object whose scheme has no class in the process, failed with "no such function: get_object_json" unless the
  application set `SqliteDataSource.NativeExtensionPath` or `REDB_SQLITE_EXTENSION`. The Pro registration now finds the
  extension shipped with `redb.SQLite` as the open registration does; an explicit path still wins. Packages: `redb.SQLite.Pro`.
- **`StringCollation` works on SQLite with the Pro package.** Ignore-case comparisons (`Contains`, `StartsWith`,
  `EndsWith` with `IgnoreCase`, `ToLower`, `ToUpper`) folded only ASCII letters there, so Cyrillic, Greek or accented
  Latin text was not found in another case; the free package already folded them. Nothing to do after the upgrade. Packages: `redb.SQLite.Pro`.
- **SQLite Pro: `GroupBy` over a whole list or dictionary field groups by the whole collection, and `g.Key` is the
  collection.** The key was empty in a flat query and its largest element in a tree, so objects with different lists shared a group, and
  reading `g.Key` as the collection threw. The key is now the one `OrderBy` and `DistinctBy` read: the list in index
  order, a dictionary as its entries in key order, so dictionaries with equal values under different keys are different
  groups. `g.Key` reads back as `List<T>`, `T[]` or `Dictionary<K,V>`, also inside an anonymous key. An empty list and a
  missing one are different groups. Flat, tree and with a window over the groups. Packages: `redb.SQLite.Pro`.
- **SQLite Pro: `OrderBy` and `DistinctBy` over a whole list or dictionary field read the whole field in a fixed order.**
  With no filter that needs the pivot, the sort read one element of the field; the pivot joined the elements in the order
  the query plan read them, so equal lists could count as different keys. The field is now one key on every path, its JSON
  text: a list as an array in index order, a dictionary as an object of its entries in key order. Lists sort by that text,
  so `[10]` comes before `[9]`. Packages: `redb.SQLite.Pro`.

## [4.8.0] — 2026-12-01

### Breaking

- **`ISqlDialect.Query_WrapPvtWithObjectJson` is replaced by `Query_WrapPvtWithObjectRows`.** Only code that implements
  `ISqlDialect` itself is affected: the new member returns the `_objects` rows of the inner id list, in its order. A new
  member `Query_WrapPvtWithIds` returns the ids of that list alone, for the Free query delete. Packages: `redb.Core`. Upgrade: [UPGRADING.md](UPGRADING.md#custom-dialects-query_wrappvtwithobjectrows).
- **The packages target .NET 10 and .NET 11; .NET 8 and .NET 9 are no longer targets.** Both reached end of support on
  10 November 2026. An application on .NET 8 or 9 stays on 4.7.x or moves to .NET 10. Packages: `redb.Core`, `redb.Core.Pro`, `redb.Postgres`, `redb.Postgres.Pro`, `redb.MSSql`, `redb.MSSql.Pro`, `redb.SQLite`, `redb.SQLite.Pro`, `redb.Export`. Upgrade: [UPGRADING.md](UPGRADING.md#net-10-and-net-11-only).
- **Tree providers take the save-interceptor pipeline.** `TreeProviderBase`, `ProTreeProviderBase` and the six stock
  tree providers have a new last constructor argument, and `RedbServiceBase.CreateTreeProvider` a new parameter. Only
  code that subclasses a tree provider or overrides `CreateTreeProvider` is affected. Packages: `redb.Core`, `redb.Core.Pro`, `redb.Postgres`, `redb.Postgres.Pro`, `redb.MSSql`, `redb.MSSql.Pro`, `redb.SQLite`, `redb.SQLite.Pro`. Upgrade: [UPGRADING.md](UPGRADING.md#custom-tree-providers-the-interceptor-pipeline).
- **`WhereHasAncestor` counts `maxDepth` up from the returned object, as `WhereHasDescendant` counts down.** `maxDepth: 1`
  keeps the objects whose parent matches; it used to limit how deep below the start of the query the ancestor was looked
  for. Calls without `maxDepth` are unchanged; calls with it set the distance they want. Packages: `redb.Core`, `redb.Core.Pro`, `redb.Postgres`, `redb.Postgres.Pro`, `redb.MSSql`, `redb.MSSql.Pro`, `redb.SQLite`, `redb.SQLite.Pro`. Upgrade: [UPGRADING.md](UPGRADING.md#wherehasancestor-maxdepth-counts-up-from-the-returned-object).
- **One `UserConfigurationService`, in `redb.Core`.** Its constructor takes the `ISqlDialect` of the provider, and the
  PostgreSQL and SQLite copies of the class are removed. Code that resolves `IUserConfigurationService` from DI changes
  nothing; code that constructs the class or names a provider copy follows the upgrade notes. Packages: `redb.Core`, `redb.Postgres`, `redb.SQLite`. Upgrade: [UPGRADING.md](UPGRADING.md#user-configuration-one-service-class).
- **`IRedbQueryProvider.ExecuteDeleteAsync(long, string? filterJson)` is removed.** It threw `NotSupportedException` on
  every shipped provider. Delete through `Query<T>().DeleteAsync()` or pass a `FilterExpression` to the other overload. Packages: `redb.Core`. Upgrade: [UPGRADING.md](UPGRADING.md#custom-query-providers-executedeleteasync-with-a-json-filter-is-removed).
- **Legacy search, aggregate and window members of `ISqlDialect` are removed.** They named functions no shipped database
  has and threw on every shipped dialect, or no provider called them; the base bodies of `QueryProviderBase` and
  `TreeQueryProviderBase` that called them are abstract or removed. Only code that implements a dialect or a provider is
  affected. Free on PostgreSQL and SQLite: `ExecuteAggregateAsync` with a JSON filter now runs instead of throwing. Packages: `redb.Core`, `redb.Postgres`, `redb.MSSql`, `redb.SQLite`. Upgrade: [UPGRADING.md](UPGRADING.md#custom-dialects-and-providers-removed-legacy-members).
- **Custom dialects: `Schemes_UpdateName` is replaced by `Schemes_Rename`; `Schemes_SelectRenamed` and `Structures_Rename`
  are new.** Only code that implements `ISqlDialect` is affected: add the three members and read `_renamed_from` in the
  scheme and structure selects, as the shipped dialects do. Packages: `redb.Core`. Upgrade: [UPGRADING.md](UPGRADING.md#custom-dialects-rename-members).
- **`AddNewObjectsAsync` no longer puts a nested new object under its referrer in the tree.** It keeps the `ParentId` it carries, as `SaveAsync` does; before, every nested new object went under the first object given. Set `ParentId` yourself or use `MoveObjectAsync` where you want the tree child. Packages: `redb.Core`. Upgrade: [UPGRADING.md](UPGRADING.md#addnewobjectsasync-a-nested-new-object-is-no-longer-put-under-its-referrer).
- **Removing a field or changing a type now needs `RedbScheme.Version`.** The sync deletes a structure with its values,
  or converts a type, only for a class whose `Version` is higher than the one the database recorded; without it the field
  stays and a warning is logged. A type changed without a raised version stops saves of that scheme
  (`RedbPropertyTypeHeldException`); it does not lose data. An older build next to a newer one changes nothing and its
  saves of that scheme are refused. `DropUnknownStructuresAsync<TProps>()` lists and deletes the fields a class no longer
  declares. Packages: `redb.Core`, `redb.Postgres`, `redb.MSSql`, `redb.SQLite`. Upgrade: [UPGRADING.md](UPGRADING.md#scheme-versions-removing-a-field-or-changing-a-type-needs-redbschemeversion).
- **Unused public members of the Pro SQL generators and the batch methods of the provider connections are no longer
  public.** `PvtSqlGenerator.GenerateExistsClause` and `GeneratePvtSelect` (no query used them) are removed with the record
  `CompiledPvtQuery` and its namespace `redb.Core.Pro.Query.Models`. `NpgsqlRedbConnection.ExecuteJsonBetweenAsync`,
  `NpgsqlRedbConnection.QueryThenAsync` and `SqlRedbConnection.QueryResultSetsAsync` are now internal. Only code that
  calls these classes directly is affected. Packages: `redb.Core.Pro`, `redb.Postgres.Pro`, `redb.MSSql.Pro`, `redb.SQLite.Pro`, `redb.Postgres`, `redb.MSSql`. Upgrade: [UPGRADING.md](UPGRADING.md#pro-sql-generators-and-provider-connections-unused-public-members-removed).
- **SQL Server: a save that names a missing object is refused, as on PostgreSQL.** A reference to an object that does not
  exist, or a parent id that names no object, was stored and read back as `null`; the save now throws the foreign key error
  of the server. The database module goes to `0.2.41`, and a role without schema rights no longer needs `ALTER` to save. Packages: `redb.MSSql`, `redb.MSSql.Pro`. Upgrade: [UPGRADING.md](UPGRADING.md#sql-server-saves-check-the-foreign-keys).
- **Pro migrations: `OnTypeChange<TFrom, TTo>().Using(...)` is removed.** A migration configured with it threw
  `NotImplementedException` when it ran. A type change of a property is converted by the scheme sync; a conversion of your
  own goes to `Transform(...)`. Packages: `redb.Postgres.Pro`, `redb.MSSql.Pro`, `redb.SQLite.Pro`. Upgrade: [UPGRADING.md](UPGRADING.md#pro-migrations-ontypechange-removed).

### Added

- **`IRedbService.WithQueryPlanner(bool)`: the query planner option `EnablePvtPrefilter` for one block of code.**
  `using (redb.WithQueryPlanner(false)) { ... }` runs the queries inside it with the query planner off (`true`: on);
  concurrent requests keep `EnablePvtPrefilter`, blocks nest. On Free, which has no planner, the block
  changes nothing; an own implementation of `IRedbService` gets that default. Packages: `redb.Core`, `redb.Postgres.Pro`, `redb.MSSql.Pro`, `redb.SQLite.Pro`.
- **A filter of redb Pro reads an element of an array or a list by its index.** `Where(e => e.SkillLevels![0] == 5)` and
  `Where(e => e.Contacts![0].Value == email)` read the element itself or one field of an element of a class; an index past
  the end is a field without a value. These filters were refused before; the free providers still refuse them. Packages: `redb.Core`, `redb.Core.Pro`.
- **Index check and repair.** `IRedbService.CheckBaseIndexesAsync()` and `redb indexes check` list every index of the base
  schema (and with Pro, of the modules in use) that the database lacks, has INVALID or has defined otherwise, with what it
  serves; `RepairBaseIndexesAsync()` and `redb indexes repair` build the missing ones online where the engine can. Packages: `redb.Core`, `redb.Postgres`, `redb.MSSql`, `redb.SQLite`, `redb.CLI`.
- **`redb export` and `redb import` carry the rename history of schemes and properties.** An exported and re-imported
  database keeps the previous names that `[RedbRename]` and `RedbScheme.RenamedFrom` recorded, so a node with a class older
  than the rename still stops at its sync. A file written by an earlier version imports as before, with no history. Packages: `redb.Export`, `redb.CLI`.
- **`[RedbRename("OldName")]` renames a stored property in place.** The scheme sync used to add the new name and, under
  the strict sync, delete the old one with its values. With the attribute, the stored property keeps its values; repeat
  it for a chain of renames. A node still running the class with the old name stops at its sync with
  `RedbRenameConflictException` instead of deleting the renamed property. The attribute stays on the property for good: its
  first name keeps the stored hashes valid. Upgrade: [UPGRADING.md](UPGRADING.md#properties-renamed-in-place-redbrename).
- **`[RedbScheme(RenamedFrom = [...])]` renames a stored scheme in place.** A changed explicit name, or a renamed or moved
  class without one, used to get a new scheme and leave every object under the old one. List the previous names and the
  stored scheme is renamed, its objects stay; a node still running a class of the old name stops with
  `RedbRenameConflictException`. Upgrade: [UPGRADING.md](UPGRADING.md#properties-renamed-in-place-redbrename).

### Changed

- **`redb init` on a SQLite file that already holds the redb schema upgrades it**, as an application start does. On
  PostgreSQL and SQL Server it refuses such a database before it runs anything, as since redb.CLI 4.7.3; upgrade it with
  `redb schema --upgrade`, or drop and create it to start over. Packages: `redb.CLI`.
- **A filter path that is not a chain of fields of the queried object is refused with one `NotSupportedException`.**
  `ContainsKey` or a dictionary indexer on something that is not a field, and a field reference the parser cannot read,
  threw `ArgumentException` with wordings of their own; an indexer on such a dictionary even reached the database with a
  made-up field name. They now throw `NotSupportedException` with the same message as the other path refusals. Packages: `redb.Core`, `redb.Core.Pro`.
- **`DeleteSubtreeAsync` runs the delete interceptors and clears the Props cache, as `DeleteAsync` does.** One
  `DeletingAsync` before the delete (an exception stops it) and one `DeletedAsync` after, with the start object and every
  descendant in `ObjectIds`; every deleted object leaves the Props cache. Before, no interceptor saw a subtree delete. Packages: `redb.Core`.
- **An older package no longer puts its database module over a newer one.** It starts with a warning when the newer module
  serves it and stops without changing anything when it does not, so nodes of two versions from 4.8.0 on may share one
  database during a rolling upgrade. The upgrade script run by hand refuses a newer module the same way before any change.
  The module goes to `0.7.26` (PostgreSQL), `0.2.45` (SQL Server), schema 13 (SQLite). Packages: `redb.Core`, `redb.Postgres`, `redb.Postgres.Pro`, `redb.MSSql`, `redb.MSSql.Pro`, `redb.SQLite`, `redb.SQLite.Pro`. Upgrade: [UPGRADING.md](UPGRADING.md#the-database-module-is-never-taken-back-by-an-older-package).
- **Free: `AnyAsync` stops at the first match.** A flat or tree query asks the database whether a matching object
  exists (`EXISTS`) instead of counting every match; the answer is the same. A query with `Skip`/`Take` still answers by
  the count of its page. Packages: `redb.Core`, `redb.Postgres`, `redb.MSSql`, `redb.SQLite`.
- **A ChangeTracking save draws keys only for the value rows it inserts.** It used to draw one for every value row of
  the object and drop most of them, so the key sequence grew by the object's row count on every save. Value row ids
  are final in the `Saved` interceptor feed; nothing to do. Packages: `redb.Core`, `redb.Core.Pro`.
- **Fewer round trips for base-field projections and lookups by id.** A `Select` that reads only base fields (id, name,
  dates, parent) no longer reads the scheme: it is one statement. On PostgreSQL Pro a query by object id no longer turns
  nested loops off while the tables have no planner statistics. See the README on statistics of a new database. Packages: `redb.Core`, `redb.Postgres.Pro`.
- **A property that changes between a single value, an array and a dictionary is no longer flipped over stored values.**
  With values stored, the scheme sync stops with `RedbCollectionKindChangeException` naming the property and both kinds;
  before, the new class read the old rows wrong and the next save dropped them. A property without values changes as before. Packages: `redb.Core`. Upgrade: [UPGRADING.md](UPGRADING.md#scheme-versions-removing-a-field-or-changing-a-type-needs-redbschemeversion).
- **Pro: a stored dictionary key that no longer reads stops the load with `RedbDictionaryKeyException`.** An enum key is
  stored by its member name; after a member is renamed or removed, loading an object with the old key now names the
  dictionary, the stored key and the key type, instead of a bare `ArgumentException`. No entry is skipped. Packages: `redb.Core`, `redb.Core.Pro`.
- **Start-up warns about missing base indexes.** One Warning names every expected index the database lacks, has INVALID or
  has defined otherwise; nothing is built at start-up. `CheckBaseIndexesOnStart = false` turns it off. Packages: `redb.Core`. Upgrade: [UPGRADING.md](UPGRADING.md#index-check-at-start-up-and-the-repair).
- **SQL Server: an OR of several `Contains` over one array reads its elements once.** `Skills.Contains("C#") ||
  Skills.Contains("Python")` becomes one check with the values in a list instead of one per value; the answers are the
  same. Packages: `redb.MSSql.Pro`.
- **PostgreSQL (Free): objects without a value for the sort key now come first when ascending and last when descending,**
  as on Pro, SQL Server and SQLite and as LINQ orders null. They came last ascending, so pages sorted by such a field
  start with other objects now; the module goes to `0.7.28` at the next start. Packages: `redb.Postgres`. Upgrade: [UPGRADING.md](UPGRADING.md#postgresql-free-objects-without-a-value-sort-first-ascending).
- **The duplicate index `IX__values__array_parent_id` is dropped.** `IX__values__array_parent_index` serves the same lookups
  and the cascade of the parent key. The upgrade removes the duplicate only where that wider index exists, on PostgreSQL,
  SQL Server and SQLite; nothing to do, UPGRADING shows how to put it back. Packages: `redb.Postgres`, `redb.MSSql`, `redb.SQLite`. Upgrade: [UPGRADING.md](UPGRADING.md#ix__values__array_parent_id-is-dropped).
- **`WhereHasAncestor(..., maxDepth: 1)` on a tree query without a root now reads the children of the matching ancestors in one statement.** Before, it collected them by one statement and sent their ids back to the server as an array parameter of the next. On 99 800 children of 20 ancestors a count went from 156 to 13 ms on PostgreSQL and from 746 to 58 ms on SQL Server; on 5 000 children from 15 to 3 ms and from 36 to 8 ms. On SQLite, `TreeQuery(parents, maxDepth: 1)` with several parents no longer reads every object of the scheme to find their children. Other depths and queries with a root keep the plans they have. Answers do not change. Packages: `redb.Postgres.Pro`, `redb.MSSql.Pro`, `redb.SQLite.Pro`.
- **PostgreSQL: a `Contains` over an array of simple values reads a rare value from its elements.** When such a
  condition is the narrow one of a filter, the matching elements are read first, up to 5 000: fewer seed the query, more
  leave it as it was. A rare value no longer walks every object of the scheme; the answers are the same. Packages: `redb.Postgres.Pro`.
- **Pro: the indexes of the streams query form are built once, at the upgrade that brings them.** Start-up no longer
  builds them again when they are missing; the index check reports them, and `RepairBaseIndexesAsync()` builds them. Packages: `redb.Postgres.Pro`, `redb.MSSql.Pro`. Upgrade: [UPGRADING.md](UPGRADING.md#pro-the-streams-indexes-are-built-once).
- **A window that reads no base field no longer joins `_objects`.** Its rows come from the fields it reads, which already
  hold only the objects of the scheme; the statement of `ToSqlStringAsync` shows the shorter form. Results are the same. Packages: `redb.Postgres.Pro`, `redb.MSSql.Pro`, `redb.SQLite.Pro`.
- **SQLite: start-up keeps the planner statistics of the file.** A file with no statistics and at least 10 000 value rows
  is analyzed once at start-up (a sampled `ANALYZE`, bounded by `MaintenanceAnalysisLimit`), and a file with statistics
  gets `PRAGMA optimize`. Without statistics SQLite could start a page from the whole scheme and take minutes on a large
  file. `KeepSqlitePlannerStatistics = false` turns it off. Packages: `redb.SQLite`, `redb.Core`.
- **SQLite: a `Contains` over an array of simple values reads a rare value from its elements.** As on PostgreSQL, when
  such a condition is the narrow one of a filter, the matching elements are read first, up to 5 000: fewer seed the
  query, more leave it as it was; the answers are the same. Packages: `redb.SQLite.Pro`.
- **Microsoft dependencies move to the 10.0.15 servicing line.** Microsoft.Extensions.*, Microsoft.Data.Sqlite, System.Security.Cryptography.Xml / Pkcs and the ASP.NET Core packages are referenced at 10.0.15 (was 10.0.13). An
  application that pins one of them lower raises its pin.

### Deprecated

- **Object permissions and roles are deprecated** and will be removed in a future major version. The permission and role
  methods, `RoleProvider` and the `DefaultCheckPermissionsOn…` settings are marked `[Obsolete]` (a warning); nothing
  changes in their behaviour in 4.x. Authorise in the application, as redb.Identity does, or use the database's own
  roles and row-level security. Users stay as the owner and the author of changes of objects. Packages: `redb.Core`.

### Fixed

- **`AddNewObjectsAsync` no longer inserts a referenced object that is already saved a second time.** Objects referring to an object saved before, by the same instance, failed with a duplicate key on `_objects`; the saved object is now written as a reference, as `SaveAsync` does, and is neither inserted nor changed. Packages: `redb.Core`.
- **A clash on the primary key of a redb table is no longer reported as a `[RedbUnique]` violation.** On PostgreSQL and SQL Server, saving an object whose id is already taken threw `RedbUniqueViolationException` with the text of a unique key; the database's own primary-key error now comes through, as it already did on SQLite. Packages: `redb.Core`.
- **A new object referred to from a class that is a dictionary value is saved with its referrer.** `SaveAsync` and `AddNewObjectsAsync` skipped it, and the save failed on a foreign key (SQL Server, SQLite) or stored a reference to an object that was never written. Packages: `redb.Core`.
- **SQLite Pro: a page sorted by a field and led by that field's values no longer starts from another filter.** A filter
  such as `Age >= 30` beside `OrderByDescending(e => e.Salary).Take(100)` could drive the statement from every matching
  object and probe the walked values for each; the walked values now always come first. Packages: `redb.SQLite.Pro`.
- **SQLite Pro: a page of a filter read from its matches no longer runs the filter once per object.** On a database
  without planner statistics a page such as `Where(e => e.Skills.Contains(x)).OrderByRedb(o => o.Id).Take(100)` could
  run for minutes on a scheme of a hundred thousand objects; the page is now read once and its objects by key. Packages: `redb.SQLite.Pro`.

## Earlier versions

Earlier releases are archived by line in [changelog/](changelog/): [4.7.x](changelog/CHANGELOG-4.7.x.md), [4.6.x](changelog/CHANGELOG-4.6.x.md), [4.5.x](changelog/CHANGELOG-4.5.x.md), [4.4.x](changelog/CHANGELOG-4.4.x.md), [4.3.x](changelog/CHANGELOG-4.3.x.md), [4.2.x](changelog/CHANGELOG-4.2.x.md), [4.1.x](changelog/CHANGELOG-4.1.x.md), [4.0.x](changelog/CHANGELOG-4.0.x.md), [3.x](changelog/CHANGELOG-3.x.md), [2.x](changelog/CHANGELOG-2.x.md), [1.x](changelog/CHANGELOG-1.x.md).
