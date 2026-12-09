using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using redb.Core;
using redb.Core.Data;
using redb.Core.Models.Configuration;
using redb.Core.Pro.Extensions;
using redb.SQLite.Pro.Extensions;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Fixtures;

/// <summary>
/// SQLite <b>Pro</b> with StringCollation set: the Pro registration of SqliteCollationFixture. On SQLite the setting is
/// the switch that installs the Unicode-aware like/lower/upper overrides on every connection; its own file, because they
/// are installed per connection.
/// </summary>
public sealed class SqliteProCollationFixture : IAsyncLifetime
{
    private const string DbFile = "redb_tests_sqlite_pro_collation.db";

    public IRedbService Redb { get; private set; } = null!;
    public ServiceProvider ServiceProvider { get; private set; } = null!;

    public async Task InitializeAsync()
    {
        var config = new ConfigurationBuilder().AddJsonFile("appsettings.json").Build();
        var cs = System.Text.RegularExpressions.Regex.Replace(
            config.GetConnectionString("Sqlite")!, @"Data Source\s*=\s*[^;]+", "Data Source=" + DbFile,
            System.Text.RegularExpressions.RegexOptions.IgnoreCase);
        var license = config["Redb:License"];

        // As in SqliteProFixture: the path is process-static and other fixtures set it; set before the first connection.
        redb.SQLite.Data.SqliteDataSource.NativeExtensionPath ??= SqliteTestSupport.ResolveNativeExtension();
        SqliteTestSupport.DeleteDbFiles(cs);

        var services = new ServiceCollection();
        services.AddLogging(b => b.AddConsole().SetMinimumLevel(LogLevel.Warning));
        services.AddRedbPro(options =>
        {
            options.UseSqlite(cs)
                .Configure(c =>
                {
                    c.PropsSaveStrategy = PropsSaveStrategy.ChangeTracking;
                    c.SkipHashValidationOnCacheCheck = false;
                    c.EnablePropsCache = false;
                    c.EnablePvtPrefilter = ProTestOptions.PvtPrefilter;
                    c.StringCollation = PostgresCollationFixture.Collation;
                    c.CacheDomain = "collation-sqlite-pro";
                });
            if (!string.IsNullOrWhiteSpace(license))
                options.WithLicense(license);
        });

        ServiceProvider = services.BuildServiceProvider();
        Redb = ServiceProvider.GetRequiredService<IRedbService>();

        try { await Redb.InitializeAsync(ensureCreated: true); }
        catch { await Redb.InitializeAsync(); }

        await Redb.SyncSchemeAsync<CollationProps>();
        await Redb.InitializeTypeRegistryAsync();

        var ctx = ServiceProvider.GetRequiredService<IRedbContext>();
        await FixtureWipeGuard.EnsureLooksLikeATestDatabaseAsync(ctx, nameof(SqliteProCollationFixture));
        await ctx.ExecuteAsync("DELETE FROM _values");
        await ctx.ExecuteAsync("DELETE FROM _objects");
    }

    public async Task DisposeAsync()
    {
        if (ServiceProvider is IAsyncDisposable ad)
            await ad.DisposeAsync();
        else
            ServiceProvider?.Dispose();
    }
}
