# RedBase — typed object storage for .NET. Schema = C# class. Zero migrations. Full LINQ. Postgres, MSSQL & SQLite.

**Trees, lists, aggregations, windows — one LINQ API.**

> **LLMs / coding agents:** canonical training contract → <https://redbase.app/llms.txt>

RedBase is a data platform for .NET that stores typed objects in a relational backend (PostgreSQL, Microsoft SQL Server, or SQLite — including embedded/offline, Blazor WebAssembly and mobile via the SQLite provider). You define schemas as plain C# classes — RedBase handles storage, indexing, querying, trees, lists, aggregation, and window functions through a single LINQ-style API.

No Entity Framework. No migrations. No 40-table Include chains. Just C# classes and one line to save, one line to load.

[![NuGet](https://img.shields.io/nuget/v/redb.Core?label=NuGet&color=blue)](https://www.nuget.org/packages/redb.Core)
[![Downloads](https://img.shields.io/nuget/dt/redb.Core?label=Downloads&color=green)](https://www.nuget.org/packages/redb.Core)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![.NET](https://img.shields.io/badge/.NET-8%20%7C%209%20%7C%2010-purple)](https://dotnet.microsoft.com)
[![Website](https://img.shields.io/badge/docs-redbase.app-orange)](https://redbase.app)
[![Website RU](https://img.shields.io/badge/docs-redb.ru-blue)](https://redb.ru)

**Contents:** [Why RedBase](#why-redbase) · [Quick Start](#quick-start) · [Packages](#packages) ·
[Installation](#installation) · [Capabilities](#capabilities) · [Architecture](#architecture) ·
[How It Compares](#how-it-compares) · [Pro](#pro) · [Documentation](#documentation) · [License](#license)

Upgrading from an earlier version: see [UPGRADING.md](UPGRADING.md) and [CHANGELOG.md](CHANGELOG.md).

---

## Why RedBase

| Problem | EF Core / Dapper | RedBase |
|---------|------------------|---------|
| 28 related tables | 40+ Include/ThenInclude, 200 lines of config | `LoadAsync<T>(id)` — 1 line, full object graph |
| Add a field | Create migration, update DbContext, deploy | Add property to C# class, done |
| Tree structures | Manual recursive CTEs, no reusable API | Built-in `TreeQuery<T>()` with CTE, depth, ancestors |
| Dynamic schema | Pain. EF doesn't support it | Native. Schema = C# class. `SyncSchemeAsync()` |
| Learn curve | DbContext, Fluent API, migrations, conventions | One interface: `IRedbService`. One attribute: `[RedbScheme]` |
| Forgot Include? | Runtime crash or silent null | Impossible — Props are always loaded |

> **Strong typing — real columns, not JSON blobs.** Each property of your `*Props` class is a row in the `_values` table, indexed, and its value goes into a column typed by the property type: `string` → `text` (`nvarchar` on SQL Server), `decimal` → `numeric(38,18)` (on SQLite the value sits in a `REAL` column by default, or in `TEXT` in the exact mode), `DateTime` → `timestamptz`. A `REAL` keeps about 15 significant digits of a decimal exactly; a value with more digits comes back as the nearest number the column holds, and from the 17th digit on that number can differ between .NET runtimes, so keep amounts that need more digits in the exact mode. The table carries real foreign keys to the object, the structure and the referenced objects, and arrays and dictionaries are normalised rows as well. Your data is queryable, filterable, and aggregatable at the SQL level — no `JSON_VALUE` hacks, no full-table JSON scans, no cast errors at runtime.

### Measured against EF Core

The examples project runs each task through redb and through an EF Core 10 twin that reads the same data from ordinary relational tables: the Employee class unfolded into 41 tables by `redb flat`, standard EF Core API, split queries, whole objects returned on both sides. Over the 98 tasks EF Core can do without raw SQL, redb Pro on PostgreSQL took 189 ms on average (median 114 ms), 160 ms on a repeated call and 154 ms with its built-in cache; EF Core took 703 ms (median 910 ms) and 730 ms on a repeated call. Both ran from the same client against the same PostgreSQL 18 server (Ryzen 5 5500U, 38 GB RAM, NVMe) over Wi-Fi; SQLite is a local file on the client (Ryzen 7 260, 32 GB RAM). In the load-by-id example EF Core sends 62 statements where redb sends 9, and every statement is a round trip to the database server. The figures show the order of magnitude, not a guarantee. Every example with its time and statement count is on the [results page](https://redbase.app/results); the code and the steps to repeat the run are in [redb.Examples](redb.Examples/README.md).

![Average and median time per example](https://raw.githubusercontent.com/redbase-app/redb/main/redb.Examples/images/results_e.png)

*Mean and median time of one example, 98 examples, one timed run each. Suffixes: `.pro` redb Pro, `.ef` EF Core, `.repeat` second pass, `.cache` redb with its props cache. Compare the bars of one database: SQLite runs locally, PostgreSQL and SQL Server over the network.*

![Seeding 100 000 objects](https://raw.githubusercontent.com/redbase-app/redb/main/redb.Examples/images/E203.png)

*Seeding 100 000 Employee objects in batches of 1000, index rebuild inside the time: redb on PostgreSQL, SQL Server and SQLite, and EF Core on PostgreSQL.*

---

## Quick Start

```csharp
// 1. Define a schema — that's your "migration"
[RedbScheme("Employee")]
public class EmployeeProps
{
    public string FirstName { get; set; } = "";
    public string LastName { get; set; } = "";
    public int Age { get; set; }
    public decimal Salary { get; set; }
    public string Department { get; set; } = "";
    public string Position { get; set; } = "";
    public DateTime HireDate { get; set; }
    public string[]? Skills { get; set; }
    public Address? HomeAddress { get; set; }
    public Dictionary<int, decimal>? BonusByYear { get; set; }
}

// 2. Sync scheme (creates storage automatically)
await redb.SyncSchemeAsync<EmployeeProps>();

// 3. Save — from E001_SaveAsync.cs
var employee = new RedbObject<EmployeeProps>
{
    name = "New Developer",
    Props = new EmployeeProps
    {
        FirstName = "Alice",
        LastName = "Johnson",
        Age = 28,
        Position = "Developer",
        Department = "Engineering",
        Salary = 85000m,
        HireDate = DateTime.Today,
        Skills = ["C#", "React", "SQL"]
    }
};
await redb.SaveAsync(employee);

// 4. Load — from E002_LoadAsync.cs
var loaded = await redb.LoadAsync<EmployeeProps>(employee.Id);
// loaded.Props.FirstName → "Alice"

// 5. Query — from E010_WhereSimple.cs
var results = await redb.Query<EmployeeProps>()
    .Where(e => e.Salary > 75000m)
    .OrderByDescending(e => e.Salary)
    .Take(100)
    .ToListAsync();

// 6. Projection — from E075_Select.cs
var projected = await redb.Query<EmployeeProps>()
    .Select(x => new { x.Props.FirstName, x.Props.LastName, x.Props.Salary })
    .ToListAsync();
```

### Create from Template

```bash
dotnet new install redb.Templates
dotnet new redb -n MyProject --db postgres   # --db postgres | mssql | sqlite (default), --pro true (default) | false
cd MyProject
dotnet run
```

Other templates: `redb-app`, `redb-worker`, `redb-razor`, `redb-blazor`, `redb-bff`, `redb-chat` (see [redb.Templates](redb.Templates/README.md)).

---

## Packages

| Package | NuGet | Description |
|---------|-------|-------------|
| `redb.Core` | [![NuGet](https://img.shields.io/nuget/v/redb.Core?label=)](https://www.nuget.org/packages/redb.Core) | Core abstractions, query builder, LINQ provider |
| `redb.Postgres` | [![NuGet](https://img.shields.io/nuget/v/redb.Postgres?label=)](https://www.nuget.org/packages/redb.Postgres) | PostgreSQL provider (free, Apache 2.0) |
| `redb.MSSql` | [![NuGet](https://img.shields.io/nuget/v/redb.MSSql?label=)](https://www.nuget.org/packages/redb.MSSql) | Microsoft SQL Server provider (free, Apache 2.0) |
| `redb.SQLite` | [![NuGet](https://img.shields.io/nuget/v/redb.SQLite?label=)](https://www.nuget.org/packages/redb.SQLite) | SQLite provider (free, Apache 2.0) — embedded/offline, native loadable extension |
| `redb.Core.Pro` | [![NuGet](https://img.shields.io/nuget/v/redb.Core.Pro?label=)](https://www.nuget.org/packages/redb.Core.Pro) | Pro engine: SQL built in C#, parallel materialization, change tracking, data migrations |
| `redb.Postgres.Pro` | [![NuGet](https://img.shields.io/nuget/v/redb.Postgres.Pro?label=)](https://www.nuget.org/packages/redb.Postgres.Pro) | PostgreSQL Pro provider with optimized query generation |
| `redb.MSSql.Pro` | [![NuGet](https://img.shields.io/nuget/v/redb.MSSql.Pro?label=)](https://www.nuget.org/packages/redb.MSSql.Pro) | MSSQL Pro provider with optimized query generation |
| `redb.SQLite.Pro` | [![NuGet](https://img.shields.io/nuget/v/redb.SQLite.Pro?label=)](https://www.nuget.org/packages/redb.SQLite.Pro) | SQLite Pro provider — pure C# (no native extension): Blazor WebAssembly & mobile |
| `redb.Export` | [![NuGet](https://img.shields.io/nuget/v/redb.Export?label=)](https://www.nuget.org/packages/redb.Export) | Database export/import: `.redb` files (JSONL/ZIP) for backup and moves between PostgreSQL, SQL Server and SQLite |
| `redb.CLI` | [![NuGet](https://img.shields.io/nuget/v/redb.CLI?label=)](https://www.nuget.org/packages/redb.CLI) | `redb` command line tool: `init`, `schema`, `export`, `import`, `flat` |
| `redb.Templates` | [![NuGet](https://img.shields.io/nuget/v/redb.Templates?label=)](https://www.nuget.org/packages/redb.Templates) | `dotnet new` project templates |

---

## Installation

```bash
# PostgreSQL (Free)
dotnet add package redb.Postgres

# or MSSQL (Free)
dotnet add package redb.MSSql

# or SQLite (Free)
dotnet add package redb.SQLite

# Pro — includes redb.Core.Pro automatically
dotnet add package redb.Postgres.Pro   # or redb.MSSql.Pro, redb.SQLite.Pro
```

Each provider package pulls in `redb.Core` (or `redb.Core.Pro`) as a transitive dependency.

### Setup & InitializeAsync

```csharp
using redb.Core;
using redb.Core.Models.Configuration;
using redb.Core.Pro.Extensions;      // AddRedbPro
using redb.Postgres.Pro.Extensions;  // UsePostgres; or redb.MSSql.Pro.Extensions, redb.SQLite.Pro.Extensions

var builder = WebApplication.CreateBuilder(args);

// Register redb Pro
builder.Services.AddRedbPro(options => options
    .UsePostgres("Host=localhost;Database=mydb;Username=postgres;Password=pass")
    // .UseMsSql("Server=localhost;Database=mydb;User Id=sa;Password=pass;TrustServerCertificate=true")
    .Configure(c =>
    {
        c.PropsSaveStrategy = PropsSaveStrategy.ChangeTracking;   // Pro: writes only the changed values
        c.EnableLazyReferences = false;   // true loads `virtual` references as stubs at any depth
        c.EnablePropsCache = true;
    }));

var app = builder.Build();

// Initialize and sync schemes
await using var scope = app.Services.CreateAsyncScope();
var redb = scope.ServiceProvider.GetRequiredService<IRedbService>();
await redb.InitializeAsync();
await redb.SyncSchemeAsync<EmployeeProps>();
```

**The props cache pays off, and only while it fits.** `EnablePropsCache` keeps materialized Props in memory
and validates a hit by the object hash. Measured on PostgreSQL Pro over 100 000 objects: a warm list of 300
objects takes 339 ms without the cache and 44 ms with it, a point load 10 ms against 2 ms, and 0.11 ms with
`SkipHashValidationOnCacheCheck`, which costs no round trip at all.

That speedup lasts only while the cache holds the objects in use. `PropsCacheMaxSize` (10 000 objects by
default) has to fit the working set: when it does not, every load evicts an object the next load needs, hits
drop to almost none, and what is left is the cost - memory, and a hash check on every lookup. In production
this looks like a cache that was fast on the first day and slower than no cache once the data grew. The cache
says so ("Props cache is full: N least recently used objects evicted within 10s"), and it also reports a slow
hit check and a run of lookups that find entries and serve none, which is a read model that does not reproduce
the saved graph and never matches its hash. Raise the size to fit the working set, or leave the cache off for
that database.

**Free version** — same pattern, just `AddRedb` instead of `AddRedbPro`:

```csharp
using redb.Core.Extensions;      // AddRedb
using redb.Postgres.Extensions;  // UsePostgres; or redb.MSSql.Extensions, redb.SQLite.Extensions

builder.Services.AddRedb(options => options
    .UsePostgres("Host=localhost;Database=mydb;Username=postgres;Password=pass"));
```

### Database Setup Options

REDB provides several ways to create the database schema:

**Option A — Automatic on startup (recommended):**

```csharp
// Creates schema if missing, then initializes
await redb.InitializeAsync(ensureCreated: true);
```

**Option B — Explicit call:**

```csharp
await redb.EnsureDatabaseAsync(); // idempotent — safe to call every time
await redb.InitializeAsync();
```

**Option C — Export SQL script for DBA / CI:**

```csharp
var sql = redb.GetSchemaScript();
File.WriteAllText("redb_schema.sql", sql);
```

**Option D — CLI tool:**

```bash
dotnet tool install --global redb.CLI

# Create schema in an existing database
redb init --connection "Host=localhost;Database=mydb;..." --provider postgres

# Export SQL to file
redb schema --provider postgres --output redb_schema.sql
```

**Several nodes on one database.** The nodes of a cluster or the replicas of a service may start together against
the same database, for example right after an upgrade. Start-up takes a schema lock for its schema work: creating the
schema, deploying the SQL module, building the indexes of the streams form (Pro) and upgrading a SQLite file. Each step
looks first without the lock; only a step that finds work takes it, looks again and does what is still missing. One
node does the work; the others wait for the lock and find it done. A database already in step takes no lock at all.

Scheme synchronization takes the same lock, at start-up and at run time alike (`SyncSchemeAsync`, modules loaded by
several workers that share a Props class, a new field reaching every node at once). A sync first only reads: a scheme
already in step, the usual case, takes no lock at all. A sync that has something to write takes the lock, looks again
and writes what is still missing. A sync called inside a transaction of your own runs without the lock, since the lock
would be released before your commit. The metadata cache of a scheme in step is not rebuilt at start-up; the service
tables (`_schemes`, `_structures`, `_scheme_metadata_cache`) are not meant to be edited by hand.

The lock is a session advisory lock on PostgreSQL and the write lock of the file on SQLite. On SQL Server it is an
application lock (`sp_getapplock`) held in `master`; on Azure SQL Database it is held in the database itself. On a SQL
Server of your own, schema work needs a login that can open `master` (every server login can, through its guest user).
No other rights are needed. A waiting node logs the wait every thirty seconds and gives up after `SchemaLockTimeout`
(15 minutes by default) with `RedbSchemaLockTimeoutException`:

```csharp
services.AddRedb(options => options
    .UsePostgres(connectionString)
    .Configure(c => c.SchemaLockTimeout = TimeSpan.FromMinutes(30))); // a very large _values builds longer
```

**Schema deployed by a DBA.** The application may connect with limited rights: a login without DDL rights, or on SQL
Server a contained database user with no access to `master`. The DBA deploys the schema with `GetSchemaScript()`,
upgrades the module with `GetUpgradeScript()` and syncs the schemes once with a privileged login. A start against such a
database in step needs no schema work, takes no lock and goes through. If schema work is found (a module behind the
package, a scheme changed in code), the start stops with an error saying to give the login access to `master` or to
deploy with the DBA scripts.

**Schema problems.** Some problems of the schema do not stop the service but need a person, for example a root field
of a scheme written twice by nodes of an older version (see UPGRADING.md, "Duplicate root structures"). Each one is
logged as an error at every start until it is resolved, and `IRedbService.SchemaProblems` lists them, so a health check
can report the service as degraded:

```csharp
var problems = redb.SchemaProblems;            // as found by the last start or scheme sync; reads no database
// or: await redb.CheckSchemaAsync(ct);        // looks again, read only
if (problems.Count > 0)
    return HealthCheckResult.Degraded(string.Join("; ", problems.Select(p => p.Message)));
```

**Free provider: the value indexes read before 4.4.0.** redb 4.3.0 (PostgreSQL) and 4.4.0 (all three providers)
replaced the value indexes that lead with the object, `(_id_structure, _id_object, <value>)` and on PostgreSQL the
covering `IX__values__structure_object_lookup`, with indexes that lead with the value: the new ones serve a filter on a
field, the old ones served reading the values of a known object. If queries of the free provider got slower after that
upgrade (on PostgreSQL, one query over a whole scheme of 38 million values went from 8.8 s to 18-20 s), a script per
provider brings the old indexes back under names of their own, `IX__values__free_*`, which later upgrades neither drop
nor check. Nothing runs it automatically and it is not part of the NuGet packages: take it from the repository and run
it once per database.

- PostgreSQL: [`redb.Postgres/sql/maintenance/free_value_indexes.sql`](redb.Postgres/sql/maintenance/free_value_indexes.sql),
  `psql -d <database> -f free_value_indexes.sql`, outside a transaction (it builds `CONCURRENTLY`, reads and writes go on).
- SQL Server: [`redb.MSSql/sql/maintenance/free_value_indexes.sql`](redb.MSSql/sql/maintenance/free_value_indexes.sql),
  `sqlcmd -S <server> -d <database> -i free_value_indexes.sql`. Writes to `_values` wait while an index is built; on
  Enterprise, Developer and Azure SQL add `WITH (ONLINE = ON)` to each `CREATE`.
- SQLite: [`redb.SQLite/sql/maintenance/free_value_indexes.sql`](redb.SQLite/sql/maintenance/free_value_indexes.sql),
  `sqlite3 <file> < free_value_indexes.sql`, with the application stopped or idle.

Every index there is updated on each save of a value: on PostgreSQL the covering one took about 1.7 GB on 38 million
values, and on SQLite the string index holds every string in full. Run the script only if free queries got slower; on
SQL Server keep an index only if its usage counters show reads. Running it again is safe, and the file lists the
statements that remove the indexes. Pro with the planner on (the default) does not need them; Pro with
`EnablePvtPrefilter = false` reads the same forms as the free provider and may gain from them as well.

**Planner statistics after a bulk load.** After a redb import, a seed or a large migration, refresh the planner
statistics again once the application has saved its first new objects, or on a schedule:
`await redb.Maintenance.AnalyzeAsync()` for the whole database, or `AnalyzeTableAsync("_values")` for the table that
matters most. A refresh corrects estimates that went stale; it is not a cure for every slow plan.

- SQL Server: `AnalyzeAsync` runs `sp_updatestats`, `AnalyzeTableAsync` runs `UPDATE STATISTICS`. The statistics of
  `_values` are built while every object id of the load sits in one block; objects saved later get ids beyond the
  block of value ids that follows it. `_objects` refreshes its statistics by itself long before `_values` reaches its
  own threshold, the two then disagree, and queries over a whole scheme can take a nested-loops plan that runs five to
  ten times slower. In our test a grouping went from 89 ms to 840 ms once a few hundred new objects were saved and the
  statistics of `_objects` were refreshed, and back to 109 ms after `UPDATE STATISTICS _values`, which took 3 seconds on
  8.4 million rows.
- SQLite never refreshes statistics by itself. `AnalyzeAsync` runs `PRAGMA analysis_limit = <limit>; ANALYZE` with the
  limit from `MaintenanceAnalysisLimit` (default 1000): a bounded sample that is fast but gives rough counts per field.
  For a full pass set `MaintenanceAnalysisLimit = 0` before the call, or run `PRAGMA analysis_limit = 0; ANALYZE;`
  yourself; in our test that took 6 seconds on a 2.45 GB file.
- PostgreSQL: autovacuum analyzes a table once enough of its rows changed, so statistics catch up on their own over
  time. After a bulk load run `ANALYZE` (or `AnalyzeAsync`) right away rather than wait for it.

### Client-side: Blazor WebAssembly & mobile

Both run on `redb.SQLite.Pro` — it is pure C#, while the Free tier hosts its SQL functions in a native
loadable extension, which a browser cannot load. Pro is free of charge and needs no key.

**Mobile (.NET MAUI)** needs nothing special: point the connection string at the app data directory.

```csharp
builder.Services.AddRedbPro(o => o
    .UseSqlite($"Data Source={Path.Combine(FileSystem.AppDataDirectory, "app.db")}"));
```

**Blazor WebAssembly** needs three things beyond the usual setup:

1. **Native relink.** For `browser-wasm` SQLite arrives as a static archive (`e_sqlite3.a`) rather than
   a shared library, so it must be linked into the runtime at build time. Install the workload and, for
   Debug runs, enable the relink explicitly:

   ```bash
   dotnet workload install wasm-tools
   ```
   ```xml
   <WasmBuildNative>true</WasmBuildNative>
   ```
   Without it the app builds against the stock runtime and fails in the browser, not at compile time.

2. **Manual initialization.** `WebAssemblyHost` does not start hosted services, so the automatic startup
   initialization never runs:

   ```csharp
   var host = builder.Build();
   var redb = host.Services.GetRequiredService<IRedbService>();
   await redb.InitializeAsync(ensureCreated: true);
   await redb.SyncSchemeAsync<NoteProps>();
   await host.RunAsync();
   ```

3. **Persistence is yours to add.** The database file lives in the browser's in-memory filesystem, so it
   is gone on reload. Persisting it (IDBFS + `syncfs`, a copy into IndexedDB/Cache API, or OPFS) is
   application-level work — RedBase does not provide it.

---

## Capabilities

### CRUD

| Feature | API | Notes |
|---------|-----|-------|
| Save single object | `SaveAsync(obj)` | Create or update |
| Load by ID | `LoadAsync<T>(id)` | Returns `RedbObject<T>` with Props |
| Bulk insert | `AddNewObjectsAsync(objects)` | New objects in bulk (COPY on PostgreSQL) instead of one INSERT each |
| Batch save | `SaveAsync(IEnumerable<IRedbObject>)` | Save multiple objects at once |
| Delete | `DeleteAsync(obj or id)`, `DeleteAsync(ids)` | Single or batch delete |
| Delete in the background | `SoftDeleteAsync(...)`, `DeleteWithPurgeAsync(ids)` | Move to trash, purge in batches |
| Unique keys | `ValueUnique`, `[RedbUnique]` | Enforced by the database, see [UNIQUE_KEYS.md](UNIQUE_KEYS.md) |
| Load-modify-save | `LoadAsync` → modify → `SaveAsync` | Standard update pattern |

### Object Graph (RedbObject References in Props)

Props can contain `RedbObject<T>` properties — single, array, or dictionary. The entire graph is saved and loaded in one call. No JOINs, no Include chains, no manual assembly.

```csharp
// Real model from redb.Examples/Models/ExampleModels.cs
[RedbScheme("Employee")]
public class EmployeeProps
{
    public string FirstName { get; set; } = "";
    public int Age { get; set; }
    public decimal Salary { get; set; }

    // Nested business class (Address with nested BuildingInfo)
    public Address? HomeAddress { get; set; }

    // Array of business classes
    public Contact[]? Contacts { get; set; }

    // RedbObject reference — single
    public RedbObject<ProjectMetricsProps>? CurrentProject { get; set; }

    // RedbObject references — array
    public RedbObject<ProjectMetricsProps>[]? PastProjects { get; set; }

    // Dictionary with RedbObject values
    public Dictionary<string, RedbObject<ProjectMetricsProps>>? ProjectMetrics { get; set; }

    // Dictionary with nested classes
    public Dictionary<string, Department>? DepartmentHistory { get; set; }

    // Tuple key dictionary
    public Dictionary<(int Year, string Quarter), string>? PerformanceReviews { get; set; }
}

// Save — entire graph persisted
await redb.SaveAsync(employee);

// Load — full graph reconstructed, all nested objects hydrated
var loaded = await redb.LoadAsync<EmployeeProps>(employee.Id);
// loaded.Props.CurrentProject.Props          — ready
// loaded.Props.PastProjects[0].Props         — ready
// loaded.Props.ProjectMetrics["Q1"].Props    — ready
```

Nested objects are real `RedbObject` instances with their own `id`, `name`, `DateCreate`, `DateModify`, and `Props`. They can be queried independently, updated in place, and participate in tree structures.

### Rich Props Structure

Props fields can be any combination of scalars, nested classes, collections, and dictionaries — arbitrarily deep. Everything is stored and fully restored on load. No table per class, no mapping.

```csharp
[RedbScheme("Analytics Record")]
public class AnalyticsRecordProps
{
    // Scalars
    public string Title { get; set; } = "";
    public int Views { get; set; }
    public decimal Revenue { get; set; }

    // Primitive arrays
    public string[]? Tags { get; set; }
    public int[]? Scores { get; set; }

    // Nested business class
    public Address? HomeAddress { get; set; }

    // Array of business classes
    public Contact[]? Contacts { get; set; }

    // Dictionary<string, primitive>
    public Dictionary<string, string>? PhoneBook { get; set; }

    // Dictionary<int, decimal>
    public Dictionary<int, decimal>? PriceList { get; set; }

    // Dictionary<string, nested class>
    public Dictionary<string, Address>? AddressBook { get; set; }

    // Dictionary<string, complex class with its own arrays and dicts>
    public Dictionary<string, ProjectInfo>? ComplexBook { get; set; }

    // Tuple key dictionary
    public Dictionary<(int, string), string>? TupleKeyDict { get; set; }
}

public class Address
{
    public string City { get; set; } = "";
    public string Street { get; set; } = "";
    public BuildingDetails? Details { get; set; }   // nesting goes deeper
}

public class ProjectInfo
{
    public string Title { get; set; } = "";
    public int Priority { get; set; }
    public string[]? Tags { get; set; }             // arrays inside dict values
    public MetricTag[]? MetricTags { get; set; }    // class arrays inside dict values
    public Dictionary<string, int>? Scores { get; set; } // dict inside dict value
}
```

All saved and loaded with a single `SaveAsync` / `LoadAsync`. Fields can be added or removed at any time — `SyncSchemeAsync` handles it.

### Where Filters

| Feature | Example | Notes |
|---------|---------|-------|
| Comparison | `.Where(e => e.Salary > 75000)` | `>`, `<`, `>=`, `<=`, `==`, `!=` |
| AND / OR / NOT | `.Where(e => e.Age >= 30 && e.Salary > 70000)` | Standard boolean logic |
| Chained Where | `.Where(...).Where(...)` | Multiple calls = AND |
| WhereIn | `.WhereIn(e => e.Department, values)` | SQL `IN (...)` clause |
| Nullable fields | `.Where(e => e.Code == null)` | IS NULL / IS NOT NULL |
| Base field filters | `.WhereRedb(o => o.DateCreate.Year == 2025)` | Filter on `_objects` table fields directly |
| WhereInRedb | `.WhereInRedb(x => x.Id, ids)` | IN on base fields — direct |

A comparison, a negated one included (`!=`, `!(p.F == x)`, `!list.Contains(p.F)`), does not return the objects whose field
has no value, as in SQL. One exception: on SQL Server Free a negated comparison of a list item's `Id`, `Value` or
`Alias`, such as `!(p.Status.Id == id)` or `!ids.Contains(p.Status.Id)`, also returns the objects without a list item.

### DateTime

**`DateTime` is a reading on a clock, `DateTimeOffset` is a moment in time.** `14:00` written as a
`DateTime` comes back as `14:00` on any machine, in any zone, through any read path. A
`DateTimeOffset` carries a real instant and keeps native .NET semantics. Base object fields
(`DateCreate`, `DateModify`, `DateBegin`, `DateComplete`) are `DateTimeOffset`, therefore instants.

`DateOnly` is stored as a date and `TimeOnly` and `TimeSpan` as their `Ticks`, so no stored form follows the host's
culture: a row written on a `ru-RU` host reads identically on an `en-US` one. Nothing to configure.

See **[DATETIME.md](DATETIME.md)** for the full type table, the precision differences between
providers, and the one trap worth knowing.

| Feature | Example |
|---------|---------|
| Comparison | `.Where(e => e.HireDate >= cutoffDate)` |
| Range | `.Where(e => e.HireDate >= start && e.HireDate < end)` |
| Extract parts | `.WhereRedb(o => o.DateCreate.Year == 2025)` |
| Ordering | `.OrderBy(e => e.HireDate)` |
| `DateOnly` / `TimeOnly` / `TimeSpan` | comparison, range and ordering on all three (`TimeOnly` and `TimeSpan` as their `Ticks`) |

### String Operations

| Feature | Example | SQL |
|---------|---------|-----|
| Contains | `.Where(e => e.Name.Contains("Smith"))` | `LIKE '%Smith%'` |
| StartsWith | `.Where(e => e.Name.StartsWith("John"))` | `LIKE 'John%'` |
| Case-insensitive | `.Contains("smith", StringComparison.OrdinalIgnoreCase)` | `ILIKE` |
| Case-insensitive, **non-English text** | needs `c.StringCollation = "und-x-icu"` — see below | `(col COLLATE "und-x-icu") ILIKE` |
| ToLower / ToUpper | `.Where(e => e.Name.ToLower().Contains("s"))` | `LOWER()` |
| Trim + Length | `.Where(e => e.Name.Trim().Length > 3)` | `TRIM()`, `LENGTH()` |

> **Searching non-English text?** A case-insensitive search folds case the way the database does, and
> two of the three fold **ASCII only**: `Contains("привет", OrdinalIgnoreCase)` finds `HELLO` but not
> `ПРИВЕТ`. Always on SQLite; on PostgreSQL only when the database was created with `LC_CTYPE=C`;
> never on SQL Server. One setting fixes every script at once, Cyrillic, Greek, Hungarian, Polish,
> Czech and French alike:
> ```csharp
> .Configure(c => c.StringCollation = "und-x-icu")
> ```
> It does not make search accent-insensitive, and on PostgreSQL it changes which index serves the search.
> Read **[COLLATION.md](COLLATION.md)** before switching it on.
>
> **On PostgreSQL, check the database ctype first**
> (`SELECT datctype FROM pg_database WHERE datname = current_database()`). With a UTF-8 ctype
> (`en_US.utf8`, `ru_RU.utf8`) plain `ILIKE` already folds every script: leave `StringCollation` unset, and
> the stock trigram index keeps serving the search. With ctype `C` or `POSIX` the setting gives correct
> folding, but pg_trgm builds no trigram from non-ASCII text under that ctype, so a non-ASCII substring
> search reads every row whatever the index; only a database with a UTF-8 ctype makes it indexed.
>
> With the setting on, Pro (planner on, the default) stops reading `IX__values__String_pattern` for
> ignore-case searches. It needs a trigram index over the same collation, and the index must match the
> configured collation exactly, so it differs per project:
> ```sql
> CREATE INDEX CONCURRENTLY "IX__values__String_pattern_und_x_icu"
>     ON _values USING gin ((_String COLLATE "und-x-icu") gin_trgm_ops) WHERE _String IS NOT NULL;
> ```
> Start-up logs a Warning while it is missing,
> [`redb.Postgres/sql/maintenance/string_collation_index.sql`](redb.Postgres/sql/maintenance/string_collation_index.sql)
> builds it for any collation, and `c.CreateStringCollationIndex = true` has Pro build it at start-up
> (`CREATE INDEX CONCURRENTLY`; under ctype `C` it serves ASCII patterns only). The free provider reads no trigram index for a substring search, with or
> without the setting.

### Nested Properties

| Feature | Example |
|---------|---------|
| Nested class field | `.Where(e => e.HomeAddress!.City == "London")` |
| Deep nesting (3+ levels) | `.Where(e => e.HomeAddress!.Building!.Floor > 10)` |

### Array Operations

| Feature | Example |
|---------|---------|
| Contains element | `.Where(e => e.Skills.Contains("C#"))` |
| Contains any (OR) | `.Where(e => e.Skills.Contains("C#") \|\| e.Skills.Contains("Python"))` |
| Contains all (AND) | `.Where(e => e.Skills.Contains("C#") && e.Skills.Contains("SQL"))` |
| Exclude element | `.Where(e => e.Skills.Contains("C#") && !e.Skills.Contains("intern"))` |
| Mixed with scalars | `.Where(e => e.Age > 30 && e.Skills.Contains("C#"))` |
| Condition on an element of a class array (Pro) | `.Where(e => e.Contacts!.Any(c => c.Type == "email" && c.IsVerified))` |

In `Any` over an array or a list of classes, every condition reads the same element. The element's own fields of a
simple type can be read; a field the element has no value for matches neither `==` nor `!=`. The free providers refuse
the form with `NotSupportedException` before any SQL.

### Dictionary Operations

| Feature | Example |
|---------|---------|
| ContainsKey | `.Where(e => e.PhoneDirectory!.ContainsKey("desk"))` |
| Indexer filter | `.Where(e => e.BonusByYear![2023] > 6000)` |
| Nested class in value | `.Where(e => e.OfficeLocations!["HQ"].City == "NY")` |
| Tuple key | `.Where(e => e.PerformanceReviews![reviewKey] == "Excellent")` |

A dictionary is stored as an unordered set of entries. A read lists them by key, the same on every provider: strings
ordinally, numbers, dates and other simple keys by value, tuple and class keys by the text they are stored under.

### Projection & Pagination

| Feature | API | Notes |
|---------|-----|-------|
| Select fields | `.Select(x => new { x.Props.FirstName, x.Props.Salary })` | Server-side projection, fetches only selected columns |
| Distinct | `.Distinct()` | Pro: one object per Props hash |
| DistinctBy | `.DistinctBy(x => x.Field)`, `.DistinctByRedb(x => x.Name)` | One object per key; in Pro with `OrderBy` (the key first), `Skip`/`Take`, and `CountAsync` counting the keys |
| OrderBy | `.OrderBy(e => e.Salary)`, `.OrderByDescending(...)` | Ascending / descending |
| ThenBy | `.ThenBy(...)`, `.ThenByDescending(...)` | Multi-field sorting |
| Skip / Take | `.Skip(10).Take(10)` | Pagination |
| FirstOrDefault | `.FirstOrDefaultAsync()` | Single result or null |

### Existence & Count

| Feature | API |
|---------|-----|
| Count | `.CountAsync()` |
| Any | `.AnyAsync()`, `.AnyAsync(predicate)` |
| All | `.AllAsync(predicate)` |

### Arithmetic & Math

| Feature | Example | SQL |
|---------|---------|-----|
| Arithmetic in Where | `.Where(e => e.Salary * 12 > 1_000_000)` | Inline `*`, `/`, `+`, `-` |
| Multi-field formulas | `.Where(e => e.Age * 1000 + e.Salary > 120_000)` | Combined expressions |
| Math.Abs | `.Where(e => Math.Abs(e.Age - 35) <= 5)` | `ABS()` |
| Arbitrary SQL function | `Sql.Function<T>("COALESCE", e.Age, 0)` | Any SQL function by name |

### Aggregation

| Feature | API | Notes |
|---------|-----|-------|
| Sum | `.SumAsync(e => e.Salary)` | Server-side `SUM` |
| Average | `.AverageAsync(e => e.Age)` | Server-side `AVG` |
| Min / Max | `.MinAsync(e => e.Salary)`, `.MaxAsync(...)` | Server-side `MIN` / `MAX` |
| Batch aggregation | `.AggregateAsync(x => new { Agg.Sum(...), Agg.Average(...), Agg.Count() })` | Multiple aggregations in one query |
| Filtered aggregation | `.Where(...).SumAsync(...)` | Filter before aggregating |
| Base-field aggregation | `.SumRedbAsync(x => x.Id)`, `.MinRedbAsync(x => x.DateCreate)` | Aggregate on `_objects` fields — direct |
| Array element aggregation | `Agg.Sum(x.Props.SkillLevels.Select(s => s))` | Sum all array elements |

### GroupBy

| Feature | API | Notes |
|---------|-----|-------|
| Group by field | `.GroupBy(x => x.Department).SelectAsync(g => new { g.Key, Agg.Sum(g, x => x.Salary) })` | Server-side GROUP BY |
| Filter + group | `.Where(...).GroupBy(...)` | WHERE before GROUP BY |
| Composite key | `.GroupBy(x => new { x.Department, x.Position })` | Multi-field grouping |
| Group by base field | `.GroupByRedb(x => x.OwnerId)` | GROUP BY on `_objects` — direct |
| Group by array element | `.GroupByArray(e => e.Contacts!, c => c.Type)` | Expands arrays into groups |
| Inner array | `.GroupByArray(e => e.Contacts!.SelectMany(c => c.Metadata!), m => m.Label)` | Groups the elements of an array inside an element |
| Array of simple values | `.GroupByArray(e => e.Skills!, s => s)`, `.GroupByArray(e => e.Address!.Building!.Amenities!, a => a)` | The element itself is the key; `Agg.Sum(g, x => x)` sums it |
| Field of a class in the element | `.GroupByArray(e => e.Items!, i => i.Place!.City)` | Nested classes of the element |
| Conditional count | `Agg.Count(g, c => c.IsVerified && c.Type == "email")` | In `SelectAsync` and `Having`, for `GroupBy` and `GroupByArray` |
| Window over array groups | `.GroupByArray(...).WithWindow(w => w.OrderBy(g => g.Key))` | Same windows as `GroupBy(...).WithWindow(...)` |
| SQL of an array grouping | `.GroupByArray(...).ToSqlStringAsync(g => ...)` | The statement that runs |

The array of `GroupByArray` is a chain of fields or `SelectMany` over an inner array; its key is a stored field, an
anonymous type of fields, or the element itself. A condition of `Agg.Count` compares fields with constants or with each
other, combines them with `&&`, `||`, `!`, tests for null and reads boolean fields. Everything else (a `SelectMany`
with a result selector, a dictionary in the path, a computed key or aggregate, a string method in a condition, an array
of list items or object references) throws `NotSupportedException` naming the form. A tree query groups only the
elements of its subtree.

### Window Functions

| Feature | API | Notes |
|---------|-----|-------|
| ROW_NUMBER | `Win.RowNumber()` | Rank within partition |
| RANK / DENSE_RANK | `Win.Rank()`, `Win.DenseRank()` | Ranking with/without gaps |
| Running sum | `Win.Sum(x.Props.Salary)` | Cumulative aggregation |
| LAG / LEAD | `Win.Lag(x.Props.Salary)`, `Win.Lead(...)` | Previous / next row values |
| FIRST_VALUE / LAST_VALUE | `Win.FirstValue(...)`, `Win.LastValue(...)` | Boundary values in partition |
| NTILE | `Win.Ntile(4)` | Divide into equal buckets |
| Custom frame | `.Frame(Frame.Rows(3))` | Sliding window: `ROWS BETWEEN N PRECEDING AND CURRENT ROW` |
| Partition by base field | `.PartitionByRedb(x => x.SchemeId)` | Direct, no Props join |
| Filter + window | `.Where(...).WithWindow(...)` | Pre-filter before windowing |
| Page of a window | `.OrderBy(...).Skip(20).Take(10).WithWindow(...)` | Pro, flat and tree queries: the window over the whole filtered set, the page returned |
| GroupBy + window | `.GroupBy(...).WithWindow(...).SelectAsync(...)` | Rank aggregated groups |

With `Take`, Pro computes the window over the fields it needs (partition, ordering, arguments, filter) and reads the
other selected fields only for the rows it returns.

### Tree Structures

Built-in hierarchical data: each object points to its parent (`ParentId`), and subtrees are read by recursive queries.
The tree services (`LoadTreeAsync`, `GetDescendantsAsync`, `GetPathToRootAsync`, `DeleteSubtreeAsync`, the cycle
check of `MoveObjectAsync`) read the shape of a subtree or a chain of ancestors in one statement and the objects in one
batch; a cycle in the parent links raises an error naming the object.

| Feature | API | Notes |
|---------|-----|-------|
| Create child | `CreateChildAsync(child, parent)` | `child` is a `TreeRedbObject<T>` |
| Bulk create | `AddNewObjectsAsync(treeObjects)` | Batch insert with pre-assigned IDs |
| Load tree | `LoadTreeAsync<T>(root, maxDepth)` | Full hierarchy with depth limit |
| Get children | `GetChildrenAsync<T>(parent)` | Direct children only |
| Get descendants | `GetDescendantsAsync<T>(node)` | All descendants recursively |
| Path to root | `GetPathToRootAsync<T>(node)` | Breadcrumb trail |
| Move subtree | `MoveObjectAsync(node, newParent)` | Reparent node and its subtree |
| Tree LINQ queries | `TreeQuery<T>().Where(...).OrderBy(...)` | Full LINQ on tree |
| Filter roots | `.WhereRoots()` | Root nodes only |
| Filter leaves | `.WhereLeaves()` | Leaf nodes only |
| Filter by level | `.WhereLevel(2)` | Nodes at specific depth |
| Children / descendants of a node | `.WhereChildrenOf(node)`, `.WhereDescendantsOf(node, maxDepth)` | Several tree filters in one query all apply |
| Scoped subtree query | `TreeQuery<T>(rootId, maxDepth)` | Query within a subtree |
| Multiple roots | `TreeQuery<T>(rootIds, maxDepth)` | Query across subtrees |
| Ancestor filter | `.WhereHasAncestor<T>(a => a.Budget > 500000)` | Filter by ancestor properties |
| Descendant filter | `.WhereHasDescendant<T>(d => d.Budget > 100000)` | Filter by descendant properties |
| Relationship check | `node.IsDescendantOfAsync<T>(ancestor, redb)` | Extension method, without loading the tree |
| DFS / BFS traversal | `.DepthFirstTraversal()`, `.BreadthFirstTraversal()` | In-memory traversal |
| Tree materialization | `.ToTreeListAsync()`, `.ToRootListAsync()`, `.ToFlatListAsync()` | Parent chains, recursive children, or flat |
| Tree stats | `TreeCollection<T>.GetStats()` | Depth, leaf count, max width |
| Aggregation on trees | `TreeQuery<T>().GroupBy(...)`, `.WithWindow(...)` | GroupBy and window functions in tree context |
| Existence | `TreeQuery<T>(root).AnyAsync(...)` | Pro stops at the first matching node |

### Lists (Reference Dictionaries)

Named lookup lists with items, useful for statuses, categories, roles.

| Feature | API |
|---------|-----|
| Create list | `RedbList.Create(name, alias)` |
| Add items | `ListProvider.AddItemsAsync(list, values, aliases)` |
| Get by name | `ListProvider.GetListByNameAsync(name)` |
| Item with linked object | `RedbListItem(list, value, alias, linkedObject)` |
| Store in Props | `Props.Status = listItem` (single), `Props.Roles = listItems` (array) |
| Filter by item value | `.Where(p => p.Status!.Value == "Active")` |
| Filter by item identity | `.Where(p => p.Status == activeItem)` |
| WhereIn on item values | `.WhereIn(p => p.Status!.Value, values)` |
| Any in item array | `.Where(p => p.Roles!.Any(r => r.Value == "Admin"))` |

### Export / Import (Database Portability)

Full database export/import via `.redb` files (JSONL, optionally ZIP-compressed). Migrate between PostgreSQL and MSSQL, create backups, replicate data.

| Feature | Notes |
|---------|-------|
| Export entire DB | `ExportService` — streams all schemes, objects, values, users, roles, permissions |
| Export filtered | Export only selected schemes by ID |
| Import | `ImportService` — streaming JSONL, bulk-insert batches |
| Compression | Optional ZIP wrapping (auto-detected on import) |
| Cross-platform | Export from PostgreSQL → Import to MSSQL (and vice versa) |
| Dry run | Preview statistics without writing |
| CLI | `redb export` / `redb import` commands |

### Users, Roles & Permissions

Built-in user management with password hashing, roles, and object-level permissions. No external identity provider required.

| Feature | API | Notes |
|---------|-----|-------|
| Create user | `UserProvider.CreateUserAsync(request)` | Login, password, name, email, phone |
| Authenticate | `UserProvider.ValidateUserAsync(login, password)` | Returns `IRedbUser?`, bcrypt by default (`IPasswordHasher`); legacy SHA256 + salt hashes keep verifying and rehash on the next password change |
| Change password | `UserProvider.ChangePasswordAsync(user, current, new)` | Verifies the current password first |
| Enable / disable | `UserProvider.EnableUserAsync(user)`, `DisableUserAsync(user)` | Soft disable |
| Search users | `UserProvider.GetUsersAsync(criteria)` | Filter by login, email, role, date range |
| Create role | `RoleProvider.CreateRoleAsync(request)` | Named role with optional description |
| Assign role | `RoleProvider.AssignUserToRoleAsync(user, role)` | Many-to-many |
| Grant permission | `GrantPermissionAsync(user or role, obj, actions)`, `CreatePermissionAsync(request)` | Per-object or per-scheme, CRUD flags |
| Check permission | `CanUserSelectObject(obj)` | Select / Insert / Update / Delete |
| Effective permissions | `GetEffectivePermissionsAsync(user, obj)` | Resolved from user + role inheritance |
| Security context | `SetCurrentUser(user)`, `CreateSystemContext()` | Ambient via `AsyncLocal`, disposable elevation |

```csharp
// Authenticate
var user = await redb.UserProvider.ValidateUserAsync("admin", "password123");
if (user != null)
{
    redb.SetCurrentUser(user);
    // All subsequent operations run as this user
}

// Temporary system elevation (skip permissions)
using (redb.CreateSystemContext())
{
    await redb.SaveAsync(sensitiveObject);
}
```

### Save Interceptors

`IRedbSaveInterceptor` sees every save and hard delete: `SavingAsync` and `DeletingAsync` before the transaction (an exception cancels the operation), `SavedAsync` and `DeletedAsync` after the commit. Under `ChangeTracking` the saved context carries the value-level changes. Inside `ExecuteAtomicAsync` all four run within the caller's transaction. With nothing registered the save pipeline pays nothing.

| Source | How | Order |
|--------|-----|-------|
| DI | `services.AddSingleton<IRedbSaveInterceptor, MyAudit>()` | first, in registration order |
| Run time | `IRedbSaveInterceptorRegistry.Add(interceptor)` returns an `IDisposable` | after DI, in subscription order |

The registry is for code that cannot reach the container the redb service was built from, such as a module loaded into its own `AssemblyLoadContext`. `AddRedb` and `AddRedbPro` register it as a singleton with `TryAdd`, so a registry put into the container before them is kept and can be shared.

- A subscription sees **every** save and delete of the process made through a redb service over that registry: scopes already open, other modules, and other redb services built over the same registry.
- An exception from its `SavingAsync` or `DeletingAsync` therefore cancels **any** save or delete of the process, not only the subscriber's own.
- It takes effect from the next operation. An operation already running keeps the set of interceptors it started with, so its Saving and Saved always reach the same interceptors.
- Disposing the handle removes the interceptor for every later operation, and the registry keeps no reference to it, so the load context can unload once the running operations end. Disposing twice, or from another thread, is safe.

```csharp
var registry = services.GetRequiredService<IRedbSaveInterceptorRegistry>();
using var subscription = registry.Add(new NotifyOnSave(hub));
// ... until the module stops
```

---

## Architecture

```mermaid
graph TD
    A["IRedbService"] --> B["Query&lt;T&gt;()"]
    A --> C["TreeQuery&lt;T&gt;()"]
    A --> D["SaveAsync / LoadAsync"]
    A --> E["SyncSchemeAsync"]
    A --> F["ListProvider"]
    A --> G["UserProvider / RoleProvider"]
    
    B --> H["ProSqlBuilder (Pro) / PVT SQL module (Free)"]
    C --> I["Recursive tree queries"]
    D --> J["IRedbContext (SQL)"]
    E --> K["Auto-migration"]
    
    H --> L["PostgreSQL / SQL Server / SQLite"]
    I --> L
    J --> L
    K --> L
```

```
IRedbService          ← single entry point
├── Query<T>()        ← flat LINQ queries  
├── TreeQuery<T>()    ← hierarchical queries (CTE)
├── SaveAsync()       ← create / update (full object graph)
├── LoadAsync<T>()    ← load by ID (with all nested objects)
├── ListProvider      ← reference dictionaries
├── UserProvider      ← users, authentication, passwords
├── RoleProvider      ← roles and user-role assignments
├── SecurityContext   ← current user, permission checks
└── SyncSchemeAsync() ← auto-migration from C# class
```

Storage is provider-based. Each `[RedbScheme]` class maps to an internal structure in the target database. Schema changes (new fields, removed fields, type changes) are handled automatically by `SyncSchemeAsync` — no migration files needed.

**Supported backends:** PostgreSQL 14+, Microsoft SQL Server 2019+, SQLite (Free through a native loadable extension,
Pro in pure C#).

### Schema lifecycle and multi-version deployments

**Read path is graceful.** When deployed code has a `Props` class without a field
that exists in the database, the materializer silently skips it. Old binaries
safely read newer data — no exception is thrown.

**Write path is destructive by default.** `InitializeAsync()` runs
`AutoSyncSchemesAsync()` which calls `SyncSchemeAsync<T>()` per scheme. By
default this **deletes** any `_structures` row not present in the C# Props
class, and every `_values` row referencing those structures is silently
removed as well:

- **PostgreSQL** — the FK `_values._id_structure -> _structures._id` is
  declared `ON DELETE CASCADE`.
- **MSSQL** — the FK is `NO ACTION` (MSSQL forbids multiple cascade paths
  into `_values`), but the trigger `TR__structures__cascade_values`
  (`INSTEAD OF DELETE` on `_structures`) deletes the dependent `_values`
  rows first, producing the same runtime effect as PostgreSQL.
- **SQLite** — the same FK is `ON DELETE CASCADE`; foreign keys are switched on for every connection.

For rolling / blue-green deployments where old and new app versions may share
the database, disable destructive sync:

```csharp
services.AddRedb(options => options
    .UsePostgres(connectionString)
    .Configure(c => c.DefaultStrictDeleteExtra = false));
```

When destructive sync is enabled and structures are actually removed, an
`ILogger.LogWarning` is emitted listing the scheme name and the structure
ids / names being deleted.

A save rewrites the full value set of the object, so the fields an older version
does not know are lost when that version saves the object: old and new versions
should not write to the same object during the multi-version window.

### Modules in a collectible AssemblyLoadContext

A module that brings its own Props types (a Tsak module, a plugin) can live in a collectible `AssemblyLoadContext` and unload while the host's redb service goes on. redb keeps no strong reference to its types: the caches keyed by type hold them weakly, and when the context unloads redb drops the module's objects from the props and list caches. The host only calls `Unload()`.

The .NET libraries keep caches of their own over the types they handled; System.Text.Json does not support unloadable assemblies otherwise ([dotnet/runtime#65323](https://github.com/dotnet/runtime/issues/65323)). On every unload redb therefore calls `ClearCache` of the hot reload handlers (`MetadataUpdateHandler`) of all loaded assemblies, as `dotnet watch` does: System.Text.Json, TypeDescriptor and the others. A failing handler is logged as a warning and the rest still run. The price is cold caches in those libraries once per unload.

What the module must release itself: its interceptor subscriptions (`IRedbSaveInterceptorRegistry`), and any redb object or service it handed to the host.

---

## How It Compares

### vs Entity Framework Core

```csharp
// EF Core — 28 related entities
var order = await context.Orders
    .Include(o => o.Customer)
    .Include(o => o.Items).ThenInclude(i => i.Product).ThenInclude(p => p.Category)
    .Include(o => o.Items).ThenInclude(i => i.Discounts)
    .Include(o => o.Shipping).ThenInclude(s => s.Address)
    .Include(o => o.Payment).ThenInclude(p => p.Transactions)
    // ... 35 more Include lines ...
    .FirstOrDefaultAsync(o => o.Id == orderId);

// RedBase — same data
var order = await redb.LoadAsync<OrderProps>(orderId);
// All nested objects, arrays, dictionaries — loaded automatically.
```

### vs MongoDB / JSONB

| Aspect | MongoDB/CosmosDB | RedBase |
|--------|------------------|---------|
| Type safety | `dynamic`, `BsonDocument` | `RedbObject<T>` — full IntelliSense |
| LINQ support | Partial | Full (Where, GroupBy, Window, Aggregation) |
| Transactions | Limited | Full ACID |
| Referential integrity | None | Built-in |
| Vendor lock-in | Yes | No (PostgreSQL / SQL Server / SQLite) |

---

## Pro

Free and Pro take the same LINQ API; they differ in the engine. Free runs queries through
the SQL module installed in the database (PL/pgSQL, T-SQL, or a native loadable extension on SQLite). Pro builds the SQL
in C#, materializes Props in parallel, and adds:

- the query planner (`EnablePvtPrefilter`, on by default) with the streams form, which reads a page, a count or an
  aggregate without pivoting every object of the scheme;
- `PropsSaveStrategy.ChangeTracking`: a save writes only the values that changed;
- data migrations of Props classes (`IRedbMigration<T>`, `MigrateAsync`);
- SQLite in pure C# (`redb.SQLite.Pro`), for Blazor WebAssembly and mobile;
- the 4.4 query work: windows with `Take` and over trees, `AnyAsync` over a tree that stops at the first node,
  faster `DistinctBy` over trees.

See [README-PRO.md](README-PRO.md).

**Pro is free of charge and needs no key.** Just add the `redb.*.Pro` packages and use them. Pro packages are proprietary (closed-source), free in production too, with no request limits.

**Need the Pro sources?** Larger companies that require them — for a security audit, source escrow, or to build in-house — can ask, and we hand them over. Write to [redbase.app](https://redbase.app).

---

## Documentation

| Resource | Link |
|----------|------|
| Website & Docs (EN) | [redbase.app](https://redbase.app) |
| Website & Docs (RU) | [redb.ru](https://redb.ru) |
| API Reference | [redbase-app.github.io/redb](https://redbase-app.github.io/redb/) |
| Architecture | [redbase.app/architecture](https://redbase.app/architecture) |
| Quick Start | [redbase.app/quickstart](https://redbase.app/quickstart) |
| Examples | [redb.Examples](redb.Examples/README.md) |
| Pro edition | [README-PRO.md](README-PRO.md) |
| Upgrading | [UPGRADING.md](UPGRADING.md): what to check and change for a new version |
| Changelog | [CHANGELOG.md](CHANGELOG.md) |
| Dates and times | [DATETIME.md](DATETIME.md) |
| Case-insensitive search | [COLLATION.md](COLLATION.md) |
| Unique keys | [UNIQUE_KEYS.md](UNIQUE_KEYS.md) |
| Command line tool | [redb.CLI](redb.CLI/README.md) |
| NuGet | [nuget.org/packages/redb.Core](https://www.nuget.org/packages/redb.Core) |

---

## License

Core packages (`redb.Core`, `redb.Postgres`, `redb.MSSql`, `redb.SQLite`, `redb.Export`,
`redb.CLI`, `redb.Templates`, `redb.PropsEditor`) are licensed under
[Apache License 2.0](LICENSE) starting from version 2.0.0.
Versions ≤ 1.3.0 published on nuget.org remain under MIT.

Pro packages (`redb.Core.Pro`, `redb.Postgres.Pro`, `redb.MSSql.Pro`, `redb.SQLite.Pro`) are proprietary (closed-source), **free of charge and need no key**, commercial production use included. Larger companies that need the Pro **sources** (audit, escrow, in-house builds) can request them — see [Pro](#pro).
