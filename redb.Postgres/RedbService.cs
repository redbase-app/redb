#pragma warning disable CS0618 // implements or uses the deprecated object permissions and roles (RedbDeprecation)
using Microsoft.Extensions.Logging;
using redb.Core;
using redb.Core.Data;
using redb.Core.Providers;
using redb.Core.Query;
using redb.Core.Serialization;
using redb.Core.Security;
using redb.Core.Models.Contracts;
using redb.Core.Models.Configuration;
using redb.Postgres.Data;
using redb.Postgres.Providers;
using redb.Postgres.Sql;

namespace redb.Postgres;

/// <summary>
/// PostgreSQL implementation of IRedbService.
/// Inherits all common logic from RedbServiceBase.
/// Only provides PostgreSQL-specific provider factories.
/// </summary>
public class RedbService : RedbServiceBase
{
    private static readonly PostgreSqlDialect _dialect = new();
    
    /// <summary>
    /// Creates a new PostgreSQL RedbService instance.
    /// </summary>
    public RedbService(IServiceProvider serviceProvider) : base(serviceProvider)
    {
        _postgresLogger = serviceProvider.GetService(typeof(ILogger<RedbService>)) as ILogger;
    }

    private readonly ILogger? _postgresLogger;

    // === POSTGRESQL-SPECIFIC IMPLEMENTATIONS ===
    
    protected override string DatabaseTypeName => "PostgreSQL";
    
    protected override ISqlDialect SqlDialect => _dialect;

    /// <summary>The indexes of a fresh PostgreSQL database of this build (PostgresIndexCatalog, generated and pinned by a test).</summary>
    protected override IReadOnlyList<Core.Models.RedbExpectedIndex> ExpectedIndexes => PostgresIndexCatalog.Base;

    /// <summary>CREATE INDEX CONCURRENTLY: reads and writes go on while it builds.</summary>
    protected override string IndexBuildStatement(Core.Models.RedbExpectedIndex index, bool online)
        => System.Text.RegularExpressions.Regex.Replace(index.CreateSql, @"^CREATE\s+(UNIQUE\s+)?INDEX\s+",
            m => m.Value.TrimEnd() + " CONCURRENTLY ", System.Text.RegularExpressions.RegexOptions.IgnoreCase);

    /// <summary>The INVALID leftover of an interrupted build is dropped CONCURRENTLY as well.</summary>
    protected override string IndexDropStatement(Core.Models.RedbExpectedIndex index)
        => $"DROP INDEX CONCURRENTLY IF EXISTS \"{index.Name}\"";

    /// <summary>
    /// On a connection of its own: CONCURRENTLY refuses to run inside a transaction block, and a build on a large table
    /// runs past any command timeout of the connection string.
    /// </summary>
    protected override async Task ExecuteIndexDdlAsync(string sql, CancellationToken cancellationToken)
    {
        if (Context is not NpgsqlRedbContext npgsql)
        {
            await Context.ExecuteAsync(sql);
            return;
        }
        await using var connection = await npgsql.DataSource.OpenConnectionAsync(cancellationToken);
        await using var command = new Npgsql.NpgsqlCommand(sql, connection) { CommandTimeout = 0 };
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    protected override string GetVersionSql => "SELECT version()";
    
    protected override string GetDatabaseSizeSql => "SELECT pg_database_size(current_database())";
    
    protected override string ContextNotRegisteredError => 
        "IRedbContext is not registered in DI container. Add NpgsqlRedbContext to configuration.";
    
    // === PROVIDER FACTORIES ===
    
    protected override ISchemeSyncProvider CreateSchemeSyncProvider(
        IRedbContext context, RedbServiceConfiguration config, string cacheDomain, ILogger? logger)
        => new PostgresSchemeSyncProvider(context, config, cacheDomain, logger);
    
    protected override IPermissionProvider CreatePermissionProvider(
        IRedbContext context, IRedbSecurityContext securityContext, ILogger? logger)
        => new PostgresPermissionProvider(context, securityContext, logger);
    
    protected override IUserProvider CreateUserProvider(
        IRedbContext context, IRedbSecurityContext securityContext, ILogger? logger)
        => new PostgresUserProvider(context, securityContext, ResolvePasswordHasher(), logger);
    
    protected override IRoleProvider CreateRoleProvider(
        IRedbContext context, IRedbSecurityContext securityContext, ILogger? logger)
        => new PostgresRoleProvider(context, securityContext, logger);
    
    protected override IListProvider CreateListProvider(
        IRedbContext context, RedbServiceConfiguration config, ISchemeSyncProvider schemeSync, ILogger? logger)
        => new PostgresListProvider(context, config, schemeSync, logger);
    
    protected override IObjectStorageProvider CreateObjectStorageProvider(
        IRedbContext context, IRedbObjectSerializer serializer, IPermissionProvider permissionProvider,
        IRedbSecurityContext securityContext, ISchemeSyncProvider schemeSync,
        RedbServiceConfiguration config, IListProvider listProvider, ILogger? logger,
        redb.Core.Interception.RedbSaveInterceptorPipeline? saveInterceptors)
        => new PostgresObjectStorageProvider(context, serializer, permissionProvider, 
            securityContext, schemeSync, config, listProvider, logger, saveInterceptors);
    
    protected override ITreeProvider CreateTreeProvider(
        IRedbContext context, IObjectStorageProvider objectStorage, IPermissionProvider permissionProvider,
        IRedbObjectSerializer serializer, IRedbSecurityContext securityContext,
        ISchemeSyncProvider schemeSync, RedbServiceConfiguration config, ILogger? logger,
        redb.Core.Interception.RedbSaveInterceptorPipeline? saveInterceptors)
        => new PostgresTreeProvider(context, objectStorage, permissionProvider, 
            serializer, securityContext, schemeSync, config, logger, saveInterceptors);
    
    protected override ILazyPropsLoader CreateLazyPropsLoader(
        IRedbContext context, ISchemeSyncProvider schemeSync, IRedbObjectSerializer serializer,
        RedbServiceConfiguration config, string cacheDomain, IListProvider listProvider, ILogger? logger)
        => new LazyPropsLoader(context, schemeSync, serializer, config, listProvider, logger);
    
    protected override IQueryableProvider CreateQueryableProvider(
        IRedbContext context, IRedbObjectSerializer serializer, ISchemeSyncProvider schemeSync,
        IRedbSecurityContext securityContext, ILazyPropsLoader lazyPropsLoader,
        RedbServiceConfiguration config, string cacheDomain, ILogger? logger)
        => new PostgresQueryableProvider(context, serializer, schemeSync, securityContext, 
            lazyPropsLoader, config, cacheDomain, logger);
    
    protected override IValidationProvider CreateValidationProvider(
        IRedbContext context, ILogger? logger)
        => new PostgresValidationProvider(context, logger);

    protected override Core.Providers.IMaintenanceProvider CreateMaintenanceProvider(
        IRedbContext context, int analysisLimit, ILogger? logger)
        => new Providers.PostgresMaintenanceProvider(context, analysisLimit, logger);

    // === DATABASE SCHEMA MANAGEMENT ===

    /// <inheritdoc />
    protected override async Task<bool> TableExistsAsync(string tableName)
    {
        var sql = "SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = @p0)";
        return await Context.ExecuteScalarAsync<bool>(sql, tableName);
    }

    /// <inheritdoc />
    protected override string ReadEmbeddedSql()
    {
        var assembly = typeof(RedbService).Assembly;
        var resourceName = "redb.Postgres.sql.redb_init.sql";

        using var stream = assembly.GetManifestResourceStream(resourceName)
            ?? throw new InvalidOperationException(
                $"Embedded resource '{resourceName}' not found. Ensure the project was built correctly.");

        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }

    /// <inheritdoc />
    protected override string? ReadEmbeddedPvtBundleSql()
    {
        var assembly = typeof(RedbService).Assembly;
        var resourceName = "redb.Postgres.sql.v2-pvt.pvt_bundle.sql";

        using var stream = assembly.GetManifestResourceStream(resourceName);
        if (stream is null)
            return null;

        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }

    /// <summary>
    /// The module pass of the base class, then the step of
    /// <see cref="RedbServiceConfiguration.CreateStringCollationIndex"/> (<see cref="EnsureStringCollationIndexAsync"/>).
    /// </summary>
    protected override async Task EnsurePvtModuleDeployedAsync()
    {
        await EnsureServerSupportedAsync();
        await base.EnsurePvtModuleDeployedAsync();

        if (Configuration.CreateStringCollationIndex && Configuration.StringCollation is null)
        {
            _postgresLogger?.LogWarning(
                "CreateStringCollationIndex is on, but StringCollation is not set: there is no collation to build an index for.");
            return;
        }

        await EnsureStringCollationIndexAsync();
    }

    /// <summary>
    /// The trigram index of <see cref="RedbServiceConfiguration.StringCollation"/>. The free forms pivot the values of an
    /// object first and filter the pivoted value, so no trigram index ever serves their string search: with
    /// <see cref="RedbServiceConfiguration.CreateStringCollationIndex"/> on, one Warning and nothing built. Pro with the
    /// planner on builds and checks the index.
    /// </summary>
    protected virtual Task EnsureStringCollationIndexAsync()
    {
        WarnStringCollationIndexHasNoEffect("free provider");
        return Task.CompletedTask;
    }

    /// <summary>The Warning of <see cref="RedbServiceConfiguration.CreateStringCollationIndex"/> on a tier that reads no trigram index.</summary>
    protected void WarnStringCollationIndexHasNoEffect(string tier)
    {
        if (!Configuration.CreateStringCollationIndex)
            return;
        _postgresLogger?.LogWarning(
            "CreateStringCollationIndex is on, but it has no effect on this tier ({Tier}): only Pro with EnablePvtPrefilter " +
            "on reads a trigram index for a string search. Nothing is built.", tier);
    }

    /// <inheritdoc />
    protected override async Task ExecuteSchemaScriptAsync(string sql)
    {
        await EnsureServerSupportedAsync();
        await Context.ExecuteAsync(sql);
    }

    // Set once the server has passed the check: it is asked once per service, not at every module pass.
    private bool _serverSupported;

    /// <summary>
    /// Refuses a server older than PostgreSQL 15 (<see cref="PostgresServerVersion"/>) with one message naming both
    /// versions, before the creation script or the module pass reaches a statement the server cannot parse.
    /// </summary>
    private async Task EnsureServerSupportedAsync()
    {
        if (_serverSupported)
            return;
        PostgresServerVersion.EnsureSupported(await Context.ExecuteScalarAsync<string>(PostgresServerVersion.Query));
        _serverSupported = true;
    }

    /// <inheritdoc />
    protected override async Task<SchemaLockHandle> OpenSchemaLockAsync(CancellationToken cancellationToken)
    {
        if (Context is not NpgsqlRedbContext npgsql)
            return SchemaLockHandle.None;
        return new AdvisoryLock(await npgsql.DataSource.OpenConnectionAsync(cancellationToken));
    }

    /// <summary>
    /// The schema lock of PostgreSQL: a session advisory lock on a connection of its own, outside any transaction.
    /// Taken with pg_try_advisory_lock, never pg_advisory_lock: a backend blocked in pg_advisory_lock holds the
    /// snapshot of its statement, and CREATE INDEX CONCURRENTLY of the node that holds the lock waits for every such
    /// snapshot, so the two would wait for each other. Advisory locks are per database, so one key serves all of them.
    /// </summary>
    private sealed class AdvisoryLock(Npgsql.NpgsqlConnection connection) : SchemaLockHandle
    {
        // "redb_sch" in ASCII.
        private const long Key = 0x726564625F736368;
        private bool _held;

        public override string Name => $"pg_advisory_lock({Key})";

        public override async Task<bool> TryAcquireAsync(CancellationToken cancellationToken)
        {
            await using var command = new Npgsql.NpgsqlCommand(_dialect.SchemaLock_TryAcquire(), connection);
            command.Parameters.Add(new Npgsql.NpgsqlParameter { Value = Key });
            _held = (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
            return _held;
        }

        public override async ValueTask DisposeAsync()
        {
            try
            {
                if (_held)
                {
                    await using var command = new Npgsql.NpgsqlCommand(_dialect.SchemaLock_Release(), connection);
                    command.Parameters.Add(new Npgsql.NpgsqlParameter { Value = Key });
                    await command.ExecuteScalarAsync();
                }
            }
            finally
            {
                // Closing ends the session too, and the session takes its advisory locks with it.
                await connection.DisposeAsync();
            }
        }
    }
}
