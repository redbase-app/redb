using redb.Core.Query;
using redb.Core.Providers;
using redb.Core.Data;
using System;
using System.Collections.Generic;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using redb.Core.Models.Contracts;
using redb.Core.Models.Configuration;

namespace redb.Core
{
    /// <summary>
    /// Main REDB service interface - composition of all providers.
    /// </summary>
    public interface IRedbService : 
        ISchemeSyncProvider,
        IObjectStorageProvider,
        ITreeProvider,
        IPermissionProvider,
        IQueryableProvider,
        IValidationProvider,
        IRedbScopeSource
    {
        // === DATABASE CONTEXT ===
        
        /// <summary>
        /// Database context for direct SQL queries.
        /// Replaces EF Core RedbContext.
        /// </summary>
        IRedbContext Context { get; }
        
        // === PROVIDERS ===
        
        /// <summary>
        /// Provider for user management.
        /// </summary>
        IUserProvider UserProvider { get; }
        
        /// <summary>
        /// Provider for role management.
        /// </summary>
        [Obsolete(RedbDeprecation.PermissionsAndRoles)]
        IRoleProvider RoleProvider { get; }
        
        /// <summary>
        /// Provider for list management.
        /// </summary>
        IListProvider ListProvider { get; }

        /// <summary>
        /// Makes this service the scope lazy loads run on, for the returned block (owner decision 2026-09-15): a data
        /// object owns no connection, and <c>RedbListItem.Object</c> or the Props of a reference stub load on the live redb
        /// scope of whoever reads them. A service is current by itself in the flow that resolved it; UI event handlers
        /// (Blazor Server, WebAssembly, MAUI) and callbacks that run in another execution context wrap their reads in
        /// <c>using (redb.BeginAccess()) { ... }</c>.
        /// </summary>
        IDisposable BeginAccess();

        /// <summary>
        /// The block form of the query planner option
        /// (<see cref="Models.Configuration.RedbServiceConfiguration.EnablePvtPrefilter"/>): the option turns the query
        /// planner on or off for the whole service, this method for the returned block only.
        /// <c>using (redb.WithQueryPlanner(false)) { ... }</c> reads the queries inside it with the query planner off, in
        /// the aggregate pivot form; <c>true</c> turns the query planner on, and it chooses the streams form where it can.
        /// Pro only; on Free, which has no
        /// planner, the block changes nothing.
        /// <para>
        /// Scope rules (an <see cref="System.Threading.AsyncLocal{T}"/>, as <see cref="BeginAccess"/>):
        /// the block holds for the flow that opened it, the awaits inside it included, and for every task started inside
        /// it (parallel queries of one block all see it); concurrent requests keep the configuration. What counts is
        /// where a query runs, not where it was built: an <c>IRedbQueryable</c> composed inside a block and enumerated
        /// after it runs with the value in effect at the enumeration, while a call such as <c>ToListAsync()</c> made inside
        /// the block keeps the block's value even if it is awaited after it. Blocks nest; disposing one restores the value
        /// before it. Open the block in the method that runs the queries: a value set inside an async method does not flow
        /// back to its caller.
        /// </para>
        /// </summary>
        IDisposable WithQueryPlanner(bool enabled) => redb.Core.Query.QueryPlannerScope.Unchanged;

        /// <summary>
        /// Loads the linked objects of <paramref name="items"/> in one query on this service's connection, publishes them
        /// on the items and returns them by id. Items already carrying their object and items without a link are skipped;
        /// an object that does not exist is absent from the result and its item stays lazy.
        /// </summary>
        Task<System.Collections.Generic.IReadOnlyDictionary<long, IRedbObject>> LoadLinkedObjectsAsync(
            System.Collections.Generic.IEnumerable<Models.Entities.RedbListItem> items, CancellationToken cancellationToken = default);

        /// <summary>
        /// Storage maintenance: planner statistics (<c>AnalyzeAsync</c> after bulk writes) and
        /// index health (<c>GetIndexStatsAsync</c>). Explicit calls only - never a side effect.
        /// </summary>
        IMaintenanceProvider Maintenance { get; }
        
        // === CONFIGURATION ===
        
        /// <summary>
        /// Current service configuration.
        /// </summary>
        RedbServiceConfiguration Configuration { get; }
        
        /// <summary>
        /// Cache domain identifier for this service instance.
        /// Used to isolate caches between different database connections.
        /// </summary>
        string CacheDomain { get; }
        
        /// <summary>
        /// Update configuration.
        /// </summary>
        void UpdateConfiguration(Action<RedbServiceConfiguration> configure);
        
        /// <summary>
        /// Update configuration via builder.
        /// </summary>
        void UpdateConfiguration(Action<RedbServiceConfigurationBuilder> configureBuilder);
        
        // === SECURITY CONTEXT ===
        
        /// <summary>
        /// Security context for user and permission management.
        /// </summary>
        IRedbSecurityContext SecurityContext { get; }
        
        /// <summary>
        /// Set current user.
        /// </summary>
        void SetCurrentUser(IRedbUser user);
        
        /// <summary>
        /// Create temporary system context.
        /// </summary>
        IDisposable CreateSystemContext();
        
        /// <summary>
        /// Get effective user ID with fallback logic.
        /// </summary>
        long GetEffectiveUserId();
        
        // === INITIALIZATION ===
        
        /// <summary>
        /// Initialize REDB system at application startup.
        /// Automatically performs:
        /// 1. Synchronization of all schemes with RedbSchemeAttribute
        /// 2. RedbObjectFactory initialization
        /// 3. AutomaticTypeRegistry initialization
        /// 4. GlobalPropsCache initialization (if enabled in configuration)
        /// 5. Setting global scheme provider for RedbObject
        /// </summary>
        /// <param name="assemblies">Assemblies to scan. If not specified - all loaded assemblies are scanned</param>
        Task InitializeAsync(params Assembly[] assemblies);

        // === DATABASE SCHEMA MANAGEMENT ===
        
        /// <summary>
        /// Ensures the REDB database schema exists.
        /// If the core tables are not found, executes the full initialization script.
        /// Safe to call on every startup — idempotent.
        /// </summary>
        Task EnsureDatabaseAsync();

        /// <summary>
        /// Returns the full SQL script that creates the REDB schema.
        /// Useful for manual database setup or CI/CD pipelines.
        /// </summary>
        string GetSchemaScript();

        /// <summary>
        /// Returns the SQL script that brings an existing database up to the module version this
        /// build requires — the same text start-up applies automatically when the connected role is
        /// allowed to. Hand it to the schema owner when it is not (see
        /// <see cref="Exceptions.RedbSchemaOutdatedException"/>). Idempotent: safe to re-run.
        /// Returns <c>null</c> for providers that have no versioned module (SQLite upgrades itself,
        /// the database file belongs to the process).
        /// </summary>
        string? GetUpgradeScript();

        /// <summary>
        /// Problems of the database schema that do not stop the service but need a person, as found by the last
        /// <see cref="InitializeAsync"/>, <see cref="CheckSchemaAsync"/> or scheme synchronization: each is logged as
        /// an error when found, at every start until resolved. Empty when the schema is sound. Shared by every instance
        /// of the service on one database (cache domain): a scoped instance of a health check sees what the start found
        /// in its own scope. Meant for a health check (Degraded while not empty); cheap, reads no database.
        /// </summary>
        IReadOnlyList<Models.RedbSchemaProblem> SchemaProblems => Array.Empty<Models.RedbSchemaProblem>();

        /// <summary>
        /// Looks for schema problems in the database again (read only, no schema lock) and returns the current list,
        /// the one <see cref="SchemaProblems"/> holds from then on.
        /// </summary>
        Task<IReadOnlyList<Models.RedbSchemaProblem>> CheckSchemaAsync(CancellationToken cancellationToken = default)
            => Task.FromResult(SchemaProblems);

        /// <summary>
        /// Compares the indexes of the database with those a fresh database of this build has: the base schema, and with
        /// Pro the indexes of the modules in use. Reports every expected index that is missing, INVALID (PostgreSQL, an
        /// interrupted concurrent build) or defined otherwise, with what it serves. Read only; indexes the database has
        /// beyond these are not reported. Also run at start-up (<c>CheckBaseIndexesOnStart</c>), which logs one Warning.
        /// </summary>
        Task<Models.RedbIndexReport> CheckBaseIndexesAsync(CancellationToken cancellationToken = default)
            => throw new NotSupportedException("This service does not check its indexes.");

        /// <summary>
        /// Builds the expected indexes the check finds missing or INVALID (an INVALID one is dropped first); an index
        /// defined otherwise is reported and never touched. <paramref name="names"/> limits it to those indexes.
        /// PostgreSQL builds with CREATE INDEX CONCURRENTLY, so reads and writes go on; SQL Server with ONLINE = ON on
        /// the editions that have it, and on the others builds nothing unless <paramref name="allowOffline"/> is set,
        /// returning the statements instead (an offline build blocks writes to the table while it runs); SQLite builds
        /// plainly. Runs under the schema lock. An explicit act: start-up never builds a missing base index. On SQLite,
        /// before it builds a unique index on the place of a value it looks for places that hold more than one row; such an
        /// index is not built, the places are listed in <see cref="Models.RedbIndexRepairResult.Duplicates"/>, nothing is
        /// deleted.
        /// </summary>
        Task<Models.RedbIndexRepairResult> RepairBaseIndexesAsync(IReadOnlyCollection<string>? names = null,
            bool allowOffline = false, CancellationToken cancellationToken = default)
            => throw new NotSupportedException("This service does not repair its indexes.");

        /// <summary>
        /// Initialize REDB system at application startup, optionally creating the database schema first.
        /// </summary>
        /// <param name="ensureCreated">If true, calls <see cref="EnsureDatabaseAsync"/> before initialization.
        /// If false and the database has no redb schema yet, initialization stops with
        /// <see cref="Exceptions.RedbSchemaMissingException"/> - creation is opt-in, never a side effect.</param>
        /// <param name="assemblies">Assemblies to scan. If not specified — all loaded assemblies are scanned.</param>
        Task InitializeAsync(bool ensureCreated, params Assembly[] assemblies);

        string dbVersion { get; }
        
        /// <summary>
        /// Database type (e.g., "PostgreSQL").
        /// </summary>
        string dbType { get; }
        
        /// <summary>
        /// Database migration version.
        /// </summary>
        string dbMigration { get; }
        
        /// <summary>
        /// Database size in bytes, as the server reports it (optional).
        /// </summary>
        long? dbSize { get; }

        /// <summary>
        /// Asynchronously retrieves the database version using the provider-specific version SQL.
        /// Intended for health probes and other non-blocking callers (the synchronous <see cref="dbVersion"/>
        /// blocks the calling thread and must not be used from request-pipeline code).
        /// </summary>
        /// <param name="cancellationToken">Cancellation token propagated to the underlying ADO.NET call.</param>
        /// <returns>Version string returned by the database, or <c>null</c> when the query yields no row.</returns>
        Task<string?> GetDbVersionAsync(CancellationToken cancellationToken = default);
    }
}
