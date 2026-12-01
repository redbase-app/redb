using Microsoft.Extensions.DependencyInjection;
using redb.Core;
using redb.Core.Models.Entities;
using redb.Export.Services;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// <c>redb init</c> (<see cref="SchemaInitService"/>) on PostgreSQL and SQL Server: into an empty database it creates the
/// schema with the module this build requires; a database that already holds the redb schema is refused before anything
/// runs. Run over an existing database, the SQL Server script dropped every foreign key and the id sequence before its
/// first CREATE TABLE failed, and the database went on without them. Scratch databases of their own, dropped afterwards.
/// </summary>
public abstract class SchemaInitTestsBase
{
    /// <summary>postgres or mssql.</summary>
    protected abstract string ProviderName { get; }

    /// <summary>The module version this build requires.</summary>
    protected abstract string RequiredVersion { get; }

    /// <summary>A new empty database of this run; the subclass drops it afterwards.</summary>
    protected abstract Task<string> NewDatabaseAsync(string suffix);

    /// <summary>A redb service over <paramref name="cs"/> with a cache domain of its own.</summary>
    protected abstract ServiceProvider Build(string cs);

    /// <summary>The first column of the first row as text.</summary>
    protected abstract Task<string?> ScalarAsync(string cs, string sql);

    /// <summary>The sequences, the foreign keys, the triggers with their state, the module version.</summary>
    protected abstract Task<List<string>> CatalogAsync(string cs);

    [Fact]
    public async Task Init_IntoAnEmptyDatabase_CreatesTheSchemaWithTheRequiredModule()
    {
        var cs = await NewDatabaseAsync("init");

        await SchemaInitService.InitializeAsync(ProviderName, cs);

        (await CatalogAsync(cs)).Should().Contain($"module {RequiredVersion}");
        await using var provider = Build(cs);
        await provider.GetRequiredService<IRedbService>().InitializeAsync(typeof(ExportService).Assembly);
    }

    [Fact]
    public async Task ASecondInit_IsRefused_AndTouchesNothing()
    {
        var cs = await NewDatabaseAsync("again");
        await SchemaInitService.InitializeAsync(ProviderName, cs);
        await using (var provider = Build(cs))
        {
            var redb = provider.GetRequiredService<IRedbService>();
            await redb.InitializeAsync(typeof(ExportService).Assembly);
            await redb.SyncSchemeAsync<SimpleProps>();
            await redb.SaveAsync(new RedbObject<SimpleProps> { name = "kept", Props = new SimpleProps { Title = "k" } });
        }
        var before = await StateAsync(cs);
        before.Should().Contain(l => l.StartsWith("fk ", StringComparison.Ordinal), "precondition: init created the foreign keys");
        before.Should().Contain(l => l.StartsWith("sequence ", StringComparison.Ordinal), "precondition: init created the id sequence");

        var initAgain = async () => await SchemaInitService.InitializeAsync(ProviderName, cs);

        (await initAgain.Should().ThrowAsync<InvalidOperationException>()).Which.Message
            .Should().Contain("already holds the redb schema").And.Contain("has changed nothing")
            .And.Contain($"redb schema --upgrade --provider {ProviderName}");
        (await StateAsync(cs)).Should().Equal(before);
    }

    private async Task<List<string>> StateAsync(string cs)
    {
        var lines = await CatalogAsync(cs);
        foreach (var table in new[] { "_schemes", "_structures", "_objects", "_values", "_users", "_roles" })
            lines.Add($"{table}={await ScalarAsync(cs, $"SELECT COUNT(*) FROM {table}")}");
        return lines;
    }
}
