using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using redb.Core;
using redb.Core.Data;
using redb.Core.Extensions;
using redb.Core.Models.Configuration;
using redb.Core.Models.Contracts;
using redb.Core.Models.Security;
using redb.Core.Providers;
using redb.Core.Query;
using redb.Core.Serialization;
using redb.Core.Services;
using redb.Postgres.Data;
using redb.Postgres.Providers;
using redb.Postgres.Sql;

namespace redb.Postgres.Extensions;

/// <summary>
/// PostgreSQL provider extensions for RedbOptionsBuilder.
/// </summary>
public static class PostgresOptionsExtensions
{
    /// <summary>
    /// Configures REDB to use PostgreSQL as the database provider.
    /// For Pro version, use AddRedbPro() from redb.Postgres.Pro package.
    /// </summary>
    /// <param name="builder">The options builder.</param>
    /// <param name="connectionString">PostgreSQL connection string. If null, must be set in Configure().</param>
    /// <returns>The options builder for chaining.</returns>
    /// <example>
    /// services.AddRedb(options => options
    ///     .UsePostgres("Host=localhost;Database=mydb;Username=user;Password=pass")
    ///     .Configure(c => c.EnablePropsCache = true));
    /// </example>
    public static RedbOptionsBuilder UsePostgres(
        this RedbOptionsBuilder builder,
        string? connectionString = null)
    {
        var infrastructure = (IRedbOptionsBuilderInfrastructure)builder;
        
        if (!string.IsNullOrEmpty(connectionString))
            infrastructure.Configuration.ConnectionString = connectionString;
        
        infrastructure.SetProviderRegistration((services, config, isPro) =>
        {
            if (isPro)
                throw new InvalidOperationException(
                    "Pro version requires redb.Postgres.Pro package. Use AddRedbPro() from redb.Postgres.Pro.Extensions.");
            
            RegisterOpenSourceServices(services, config);
        });
        
        return builder;
    }
    
    /// <summary>
    /// Registers OpenSource PostgreSQL services.
    /// Called by UsePostgres() and can be used by Pro version as fallback.
    /// </summary>
    public static void RegisterOpenSourceServices(IServiceCollection services, RedbServiceConfiguration config)
    {
        // DataSource and Context
        if (!string.IsNullOrEmpty(config.ConnectionString))
        {
            // Factory registration hands OWNERSHIP to the container: disposing the provider disposes
            // the NpgsqlDataSource and closes its pool. The old instance-registration form left the
            // pool open forever - every container restart (module hot-reload, tests) stacked another
            // orphaned pool of idle sessions until the server-side pruner got them (2026-09-09).
            services.AddSingleton(_ => Data.NpgsqlDataSourceFactory.Create(config.ConnectionString, config.StringCollation, config.EnableLazyReferences));
            services.AddScoped<IRedbContext>(sp => 
                new NpgsqlRedbContext(sp.GetRequiredService<Npgsql.NpgsqlDataSource>()) { BulkInsertTimeout = config.BulkInsertTimeout });
        }
        
        // Security
        services.AddScoped<IRedbSecurityContext>(sp => 
            AmbientSecurityContext.GetOrCreateDefault());
        
        // SQL Dialect. Constructed from the configuration rather than registered by type, so the
        // collation travels with the dialect instead of living in a process-wide static.
        services.AddSingleton<ISqlDialect>(_ => new PostgreSqlDialect(config.StringCollation));
        
        // Core providers
        services.AddScoped<ISchemeSyncProvider, PostgresSchemeSyncProvider>();
        services.AddScoped<IObjectStorageProvider, PostgresObjectStorageProvider>();
        services.AddScoped<IUserProvider, PostgresUserProvider>();
        services.AddScoped<IPermissionProvider, PostgresPermissionProvider>();
        services.AddScoped<IRedbObjectSerializer, SystemTextJsonRedbSerializer>();
        #pragma warning disable CS0618 // per-user configuration is deprecated (RedbDeprecation.UserConfiguration); still registered until the next major
        services.AddScoped<Core.Configuration.IUserConfigurationService, Core.Configuration.UserConfigurationService>();
        #pragma warning restore CS0618
        
        // Query providers
        services.AddScoped<ILazyPropsLoader, LazyPropsLoader>();
        services.AddScoped<IQueryableProvider, PostgresQueryableProvider>();
        services.AddScoped<ITreeProvider, PostgresTreeProvider>();
        services.AddScoped<IListProvider>(sp => sp.GetRequiredService<IRedbService>().ListProvider); // one per scope: the service's own
        services.AddScoped<IValidationProvider, PostgresValidationProvider>();
        
        // Background deletion service (singleton + hosted service)
        services.AddSingleton<BackgroundDeletionService>();
        services.AddSingleton<IBackgroundDeletionService>(sp => sp.GetRequiredService<BackgroundDeletionService>());
        services.AddHostedService(sp => sp.GetRequiredService<BackgroundDeletionService>());
        
        // Main service
        services.AddScoped<IRedbService, RedbService>();
    }
}

