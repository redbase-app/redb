using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using redb.Core.Extensions;
using redb.Core.Models.Configuration;
using redb.SQLite.Data;
using redb.SQLite.Extensions;
using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.Sqlite;

/// <summary>The index check and its repair on a SQLite file, see <see cref="IndexRepairTestsBase"/>.</summary>
public class SqliteIndexRepairTests : IndexRepairTestsBase
{
    private readonly Dictionary<string, string> _files = new();

    protected override Task<string> CreateDatabaseAsync(string name)
    {
        SqliteDataSource.NativeExtensionPath ??= SqliteTestSupport.ResolveNativeExtension();
        var path = Path.Combine(Path.GetTempPath(), name + ".db");
        _files[name] = path;
        return Task.FromResult($"Data Source={path}");
    }

    protected override Task DropDatabaseAsync(string name)
    {
        SqliteConnection.ClearAllPools();
        if (_files.TryGetValue(name, out var path))
            foreach (var file in new[] { path, path + "-wal", path + "-shm" })
            {
                try { if (File.Exists(file)) File.Delete(file); }
                catch (IOException) { }
            }
        return Task.CompletedTask;
    }

    protected override void AddRedb(IServiceCollection services, string connectionString, Action<RedbServiceConfiguration> configure)
        => services.AddRedb(o => o.UseSqlite(connectionString).Configure(configure));

    protected override string DropIndexSql(string table, string index) => $"DROP INDEX \"{index}\"";

    protected override string CreateOtherIndexSql(string index) => $"CREATE INDEX \"{index}\" ON _objects (_note)";

    // Schema version 2 is the last one before _objects._value_unique (step 3 of the SQLite schema upgrades).
    protected override string[] MakeSchemaOlderSql =>
    [
        "DROP INDEX \"UIX__objects__scheme_unique\"",
        "ALTER TABLE _objects DROP COLUMN _value_unique",
        "PRAGMA user_version = 2",
    ];
}
