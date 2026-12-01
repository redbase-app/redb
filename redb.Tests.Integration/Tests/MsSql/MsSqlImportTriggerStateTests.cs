using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using redb.Core;
using redb.Core.Data;
using redb.Core.Extensions;
using redb.Core.Models.Entities;
using redb.Export.Providers;
using redb.Export.Services;
using redb.MSSql.Extensions;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.MsSql;

/// <summary>
/// An import into SQL Server turns off the table triggers for the load and turns on afterwards exactly the ones that were
/// on. It ran ENABLE TRIGGER ALL, which also switched on tr_auto_create_node_permissions, a trigger the schema keeps off
/// (as on PostgreSQL): after any import every new object got permission rows the application does not write. The
/// triggers turned off are kept in a table of the database, so a parallel load that dies leaves the next run the list.
/// </summary>
public class MsSqlImportTriggerStateTests : IAsyncLifetime
{
    private string _server = null!;
    private readonly List<string> _databases = [];
    private readonly List<string> _files = [];

    public Task InitializeAsync()
    {
        _server = new ConfigurationBuilder().AddJsonFile("appsettings.json").Build().GetConnectionString("MSSql")!;
        return Task.CompletedTask;
    }

    public async Task DisposeAsync()
    {
        SqlConnection.ClearAllPools();
        foreach (var database in _databases)
            await ExecuteAsync(Master(),
                $"IF DB_ID('{database}') IS NOT NULL BEGIN ALTER DATABASE [{database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{database}] END");
        foreach (var file in _files)
            File.Delete(file);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task AnImport_LeavesEveryTriggerAsItFoundIt(int parallelism)
    {
        var file = await ExportOfSeededAsync();
        var target = await SeededAsync("dst");
        var before = await TriggersAsync(target);
        before.Should().Contain("tr_auto_create_node_permissions disabled=1", "precondition: the schema keeps it off");

        await using (var provider = ProviderFactory.Create("mssql"))
        {
            await provider.OpenAsync(target);
            await new ImportService(provider, verbose: false, batchSize: 1000, parallelism: parallelism)
                .ImportAsync(file, clean: true, dryRun: false);
        }
        RedbKeyGeneratorBase.ClearAllCaches();

        (await TriggersAsync(target)).Should().Equal(before);
        (await ScalarAsync(target, "SELECT COUNT(*) FROM sys.tables WHERE name = '_import_disabled_triggers'")).Should().Be("0");
    }

    [Fact]
    public async Task TheTriggersADeadLoadTurnedOff_AreTurnedOnByTheNextRun_AndNoOthers()
    {
        var target = await SeededAsync("dead");
        var before = await TriggersAsync(target);

        // A load that turned the triggers off and died.
        await using (var dead = ProviderFactory.Create("mssql"))
        {
            await dead.OpenAsync(target);
            await dead.DisableConstraintsAsync();
        }
        (await TriggersAsync(target)).Should().OnlyContain(t => t.EndsWith("disabled=1", StringComparison.Ordinal));

        // The next run turns off nothing more and turns on what the dead one turned off.
        await using (var next = ProviderFactory.Create("mssql"))
        {
            await next.OpenAsync(target);
            await next.DisableConstraintsAsync();
            await next.EnableConstraintsAsync();
        }

        (await TriggersAsync(target)).Should().Equal(before);
    }

    private async Task<List<string>> TriggersAsync(string cs)
    {
        var lines = new List<string>();
        await using var connection = new SqlConnection(cs);
        await connection.OpenAsync();
        await using var command = new SqlCommand(
            "SELECT name + ' disabled=' + CAST(is_disabled AS varchar(1)) FROM sys.triggers WHERE parent_class = 1 ORDER BY name", connection);
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
            lines.Add(reader.GetString(0));
        return lines;
    }

    private async Task<string> ExportOfSeededAsync()
    {
        var source = await SeededAsync("src");
        var file = Path.Combine(Path.GetTempPath(), $"redb-export-trg-{Guid.NewGuid():N}.redb");
        _files.Add(file);
        await using var provider = ProviderFactory.Create("mssql");
        await provider.OpenAsync(source);
        await new ExportService(provider, verbose: false, batchSize: 1000).ExportAsync(file, null, compress: false, dryRun: false);
        return file;
    }

    private async Task<string> SeededAsync(string suffix)
    {
        var name = $"redb_export_trg_{Guid.NewGuid().ToString("N")[..12]}_{suffix}";
        _databases.Add(name);
        await ExecuteAsync(Master(), $"CREATE DATABASE [{name}]");
        var cs = new SqlConnectionStringBuilder(_server) { InitialCatalog = name }.ConnectionString;

        var services = new ServiceCollection();
        services.AddLogging(b => b.SetMinimumLevel(LogLevel.Warning));
        services.AddRedb(options => options.UseMsSql(cs).Configure(c => c.CacheDomain = $"trg-{Guid.NewGuid():N}"));
        await using var provider = services.BuildServiceProvider();
        var redb = provider.GetRequiredService<IRedbService>();
        await redb.InitializeAsync(ensureCreated: true, typeof(ExportService).Assembly);
        await redb.SyncSchemeAsync<SimpleProps>();
        await redb.SaveAsync(new RedbObject<SimpleProps> { name = $"{suffix}-object", Props = new SimpleProps { Title = suffix } });
        return cs;
    }

    private string Master() => new SqlConnectionStringBuilder(_server) { InitialCatalog = "master" }.ConnectionString;

    private static async Task<string?> ScalarAsync(string cs, string sql)
    {
        await using var connection = new SqlConnection(cs);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        return Convert.ToString(await command.ExecuteScalarAsync());
    }

    private static async Task ExecuteAsync(string cs, string sql)
    {
        await using var connection = new SqlConnection(cs);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }
}
