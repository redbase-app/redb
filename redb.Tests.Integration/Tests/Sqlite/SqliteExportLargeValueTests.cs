using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using redb.Core.Extensions;
using redb.SQLite.Extensions;
using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.Sqlite;

/// <summary><see cref="ExportLargeValueTestsBase"/> on SQLite, scratch files deleted afterwards.</summary>
public class SqliteExportLargeValueTests : ExportLargeValueTestsBase, IAsyncLifetime
{
    private readonly List<string> _databases = [];
    private readonly List<string> _files = [];

    protected override string ProviderName => "sqlite";

    public Task InitializeAsync() => Task.CompletedTask;

    public Task DisposeAsync()
    {
        SqliteConnection.ClearAllPools();
        foreach (var database in _databases)
            SqliteTestSupport.DeleteDbFiles(database);
        foreach (var file in _files)
            File.Delete(file);
        return Task.CompletedTask;
    }

    protected override Task<string> NewDatabaseAsync(string suffix)
    {
        global::redb.SQLite.Data.SqliteDataSource.NativeExtensionPath ??= SqliteTestSupport.ResolveNativeExtension();
        var cs = $"Data Source=redb_tests_export_large_{suffix}_{Guid.NewGuid():N}.db";
        SqliteTestSupport.DeleteDbFiles(cs);
        _databases.Add(cs);
        return Task.FromResult(cs);
    }

    protected override ServiceProvider Build(string cs)
    {
        var services = new ServiceCollection();
        services.AddLogging(b => b.SetMinimumLevel(LogLevel.Warning));
        services.AddRedb(options =>
        {
            options.UseSqlite(cs);
            options.Configure(c => c.CacheDomain = $"export-large-{Guid.NewGuid():N}");
        });
        return services.BuildServiceProvider();
    }

    protected override string NewFile()
    {
        var file = Path.Combine(Path.GetTempPath(), $"redb-export-large-{Guid.NewGuid():N}.redb");
        _files.Add(file);
        return file;
    }

    protected override Task AllowFlatSourceAsync(string cs) => Task.CompletedTask;

    protected override string TableWithColumnSql(string column) =>
        "SELECT m.name FROM sqlite_master m WHERE m.type = 'table' AND EXISTS " +
        $"(SELECT 1 FROM pragma_table_info(m.name) p WHERE p.name = '{column}')";

    protected override string TextLengthSql(string table, string column) => $"SELECT length(\"{column}\") FROM \"{table}\"";

    protected override string BytesLengthSql(string table, string column) => $"SELECT length(\"{column}\") FROM \"{table}\"";

    protected override async Task<string?> ScalarAsync(string cs, string sql)
    {
        await using var connection = new SqliteConnection(cs);
        await connection.OpenAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        var value = await command.ExecuteScalarAsync();
        return value is null or DBNull ? null : Convert.ToString(value, System.Globalization.CultureInfo.InvariantCulture);
    }
}
