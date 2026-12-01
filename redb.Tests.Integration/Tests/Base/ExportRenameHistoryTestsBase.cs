using System.Text.RegularExpressions;
using Microsoft.Extensions.DependencyInjection;
using redb.Core;
using redb.Core.Data;
using redb.Core.Exceptions;
using redb.Core.Models.Entities;
using redb.Export.Providers;
using redb.Export.Services;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// redb.Export carries <c>_schemes._renamed_from</c> and <c>_structures._renamed_from</c>: the rename history the sync
/// reads to stop a class older than a rename. Without it a database that went through an export and an import let the
/// old class add its old names again. A file written before the columns existed imports as before, with no history.
/// Every test runs on scratch databases of its own; the subclass creates and drops them.
/// </summary>
public abstract class ExportRenameHistoryTestsBase
{
    private const string PropertyScheme = "redb.Tests.Integration.Models.RenameBasicV1";
    private const string RenamedScheme = "rename_scheme_v2";
    private const string GhostScheme = "rename_scheme_ghost";

    /// <summary>The provider name of <see cref="ProviderFactory"/>: postgres, mssql or sqlite.</summary>
    protected abstract string ProviderName { get; }

    /// <summary>A new empty database of this run; the subclass drops it afterwards.</summary>
    protected abstract Task<string> NewDatabaseAsync(string suffix);

    /// <summary>A redb service over <paramref name="cs"/> with a cache domain of its own.</summary>
    protected abstract ServiceProvider Build(string cs);

    /// <summary>The first column of the first row as text (a blob as hex), null for SQL NULL or no row.</summary>
    protected abstract Task<string?> ScalarAsync(string cs, string sql);

    /// <summary>Runs a statement on <paramref name="cs"/>.</summary>
    protected abstract Task ExecuteSqlAsync(string cs, string sql);

    /// <summary>The first two columns of every row as text.</summary>
    protected abstract Task<List<(string? First, string? Second)>> PairsAsync(string cs, string sql);

    /// <summary>A value of a reader as the text the assertions compare: a blob as hex.</summary>
    protected static string? AsText(object? value) => value switch
    {
        null or DBNull => null,
        byte[] bytes => Convert.ToHexString(bytes),
        _ => value.ToString(),
    };

    /// <summary>A file the subclass deletes afterwards.</summary>
    protected abstract string NewFile();

    [Fact]
    public async Task ARoundTrip_KeepsTheRenameHistory_TheNewClassesSyncAsANoOp_AndTheOldClassesStop()
    {
        var source = await RenamedSourceAsync();
        var before = await HistoryAsync(source);

        var target = await NewEmptyAsync("dst");
        await ImportAsync(target, await ExportAsync(source, null));

        (await HistoryAsync(target)).Should().Equal(before, "the history travels as the stored JSON text");
        await NewClassesAreANoOpAsync(target);
        await OldClassesStopAsync(target);
    }

    [Fact]
    public async Task ASchemeFilteredExport_CarriesTheHistoryOfTheSchemesItExports()
    {
        var source = await RenamedSourceAsync();
        var before = await HistoryAsync(source);
        var schemeIds = new[]
        {
            long.Parse((await ScalarAsync(source, $"SELECT _id FROM _schemes WHERE _name = '{PropertyScheme}'"))!),
            long.Parse((await ScalarAsync(source, $"SELECT _id FROM _schemes WHERE _name = '{RenamedScheme}'"))!),
            long.Parse((await ScalarAsync(source, $"SELECT _id FROM _schemes WHERE _name = '{GhostScheme}'"))!),
        };

        var target = await NewEmptyAsync("dst");
        await ImportAsync(target, await ExportAsync(source, schemeIds));

        (await HistoryAsync(target)).Should().Equal(before);
        await OldClassesStopAsync(target);
    }

    [Fact]
    public async Task AFileWrittenBeforeTheColumns_ImportsAsBefore_WithNoHistory()
    {
        var source = await RenamedSourceAsync();
        var file = await ExportAsync(source, null);

        // A file of an older redb.Export: the same records without the property.
        var lines = await File.ReadAllLinesAsync(file);
        lines.Count(l => l.Contains("\"renamed_from\":", StringComparison.Ordinal)).Should().Be(4,
            "precondition: the export writes the history of the two renamed schemes and of the two renamed properties");
        await File.WriteAllLinesAsync(file,
            lines.Select(l => Regex.Replace(l, @",""renamed_from"":""(?:[^""\\]|\\.)*""", "")));

        var target = await NewEmptyAsync("dst");
        await ImportAsync(target, file);

        (await ScalarAsync(target, "SELECT COUNT(*) FROM _schemes WHERE _renamed_from IS NOT NULL")).Should().Be("0");
        (await ScalarAsync(target, "SELECT COUNT(*) FROM _structures WHERE _renamed_from IS NOT NULL")).Should().Be("0");
        (await ScalarAsync(target, $"SELECT COUNT(*) FROM _schemes WHERE _name = '{RenamedScheme}'")).Should().Be("1",
            "everything else of the file is imported");
    }

    /// <summary>
    /// A database where a property of <see cref="RenameBasicV1"/> (and one of its nested class) and the scheme of
    /// <see cref="SchemeRenameV1"/> were renamed by the sync, each with an object stored before the rename. The scheme of
    /// <see cref="SchemeRenameGuardV1"/> is renamed as a version this process does not have would leave it: this process
    /// declares <see cref="SchemeRenameV2"/>, so to it the name of <see cref="SchemeRenameV1"/> is free again, and only a
    /// scheme renamed by a class it does not have shows the guard.
    /// </summary>
    private async Task<string> RenamedSourceAsync()
    {
        var source = await NewEmptyAsync("src");
        await using var provider = Build(source);
        var redb = provider.GetRequiredService<IRedbService>();
        await InitializeAsync(redb);

        await redb.SyncSchemeAsync<RenameBasicV1>();
        await redb.SaveAsync(new RedbObject<RenameBasicV1>
        {
            name = "renamed-props",
            Props = new RenameBasicV1 { Title = "t", Count = 1, Address = new RenameAddressV1 { City = "Paris", Street = "Rue" } },
        });
        await redb.SyncSchemeAsync<RenameBasicV2>();

        await redb.SyncSchemeAsync<SchemeRenameV1>();
        await redb.SaveAsync(new RedbObject<SchemeRenameV1> { name = "renamed-scheme", Props = new SchemeRenameV1 { Title = "s" } });
        await redb.SyncSchemeAsync<SchemeRenameV2>();

        var guard = await redb.SyncSchemeAsync<SchemeRenameGuardV1>();
        await redb.SaveAsync(new RedbObject<SchemeRenameGuardV1> { name = "renamed-away", Props = new SchemeRenameGuardV1 { Title = "g" } });
        await ExecuteSqlAsync(source,
            $"UPDATE _schemes SET _name = '{GhostScheme}', _renamed_from = '[\"{typeof(SchemeRenameGuardV1).FullName}\"]' WHERE _id = {guard.Id}");

        (await ScalarAsync(source, $"SELECT _renamed_from FROM _schemes WHERE _name = '{RenamedScheme}'"))
            .Should().Be("[\"redb.Tests.Integration.Models.SchemeRenameV1\"]", "precondition: the scheme rename is recorded");
        (await ScalarAsync(source, "SELECT COUNT(*) FROM _structures WHERE _renamed_from IS NOT NULL"))
            .Should().Be("2", "precondition: Title and the nested City are recorded");
        return source;
    }

    /// <summary>Every row with a history, as table:id=text, in id order.</summary>
    private async Task<List<string>> HistoryAsync(string cs)
    {
        var rows = new List<string>();
        foreach (var table in new[] { "_schemes", "_structures" })
        {
            var pairs = await PairsAsync(cs, $"SELECT _id, _renamed_from FROM {table} WHERE _renamed_from IS NOT NULL ORDER BY _id");
            rows.AddRange(pairs.Select(p => $"{table}:{p.First}={p.Second}"));
        }
        rows.Should().HaveCount(4, "two renamed schemes and two renamed properties");
        return rows;
    }

    /// <summary>The classes of the renamed version find everything in place: no structure or scheme changes.</summary>
    private async Task NewClassesAreANoOpAsync(string cs)
    {
        const string structuresSql = "SELECT COUNT(*) FROM _structures";
        var structures = await ScalarAsync(cs, structuresSql);
        var hash = await ScalarAsync(cs, $"SELECT _structure_hash FROM _schemes WHERE _name = '{PropertyScheme}'");
        var history = await HistoryAsync(cs);

        await using var provider = Build(cs);
        var redb = provider.GetRequiredService<IRedbService>();
        await InitializeAsync(redb);
        await redb.SyncSchemeAsync<RenameBasicV2>();
        await redb.SyncSchemeAsync<SchemeRenameV2>();

        (await ScalarAsync(cs, structuresSql)).Should().Be(structures);
        (await ScalarAsync(cs, $"SELECT _structure_hash FROM _schemes WHERE _name = '{PropertyScheme}'")).Should().Be(hash);
        (await HistoryAsync(cs)).Should().Equal(history);
        (await ScalarAsync(cs, $"SELECT COUNT(*) FROM _schemes WHERE _name = '{typeof(SchemeRenameV1).FullName}'")).Should().Be("0");

        var loaded = await redb.Query<RenameBasicV2>().Where(x => x.Heading == "t").ToListAsync();
        loaded.Should().ContainSingle().Which.Props.Address.Town.Should().Be("Paris", "the values stay under the renamed fields");
    }

    /// <summary>The classes of the version before the rename stop at their sync instead of adding the old names again.</summary>
    private async Task OldClassesStopAsync(string cs)
    {
        await using var provider = Build(cs);
        var redb = provider.GetRequiredService<IRedbService>();
        await InitializeAsync(redb);

        var oldProperties = async () => await redb.SyncSchemeAsync<RenameBasicV1>();
        await oldProperties.Should().ThrowAsync<RedbRenameConflictException>();

        var oldScheme = async () => await redb.SyncSchemeAsync<SchemeRenameGuardV1>();
        (await oldScheme.Should().ThrowAsync<RedbRenameConflictException>()).Which.StoredNames.Should().Equal(GhostScheme);

        (await ScalarAsync(cs, $"SELECT COUNT(*) FROM _structures WHERE _name IN ('Title', 'City') AND _id_scheme IN " +
                               $"(SELECT _id FROM _schemes WHERE _name = '{PropertyScheme}')")).Should().Be("0",
            "the refused syncs added nothing");
        (await ScalarAsync(cs, $"SELECT COUNT(*) FROM _schemes WHERE _name = '{typeof(SchemeRenameGuardV1).FullName}'"))
            .Should().Be("0", "the old scheme is not created again");
    }

    private async Task<string> NewEmptyAsync(string suffix)
    {
        var cs = await NewDatabaseAsync(suffix);
        await using var provider = Build(cs);
        await provider.GetRequiredService<IRedbService>().InitializeAsync(ensureCreated: true, typeof(ExportService).Assembly);
        return cs;
    }

    /// <summary>
    /// Start-up without the scheme scan of the test assembly: it would sync every attributed test class, the renamed
    /// versions included, before the scenario's older classes.
    /// </summary>
    private static Task InitializeAsync(IRedbService redb) => redb.InitializeAsync(typeof(ExportService).Assembly);

    private async Task<string> ExportAsync(string cs, long[]? schemeIds)
    {
        var file = NewFile();
        await using var provider = ProviderFactory.Create(ProviderName);
        await provider.OpenAsync(cs);
        await new ExportService(provider, verbose: false, batchSize: 1000).ExportAsync(file, schemeIds, compress: false, dryRun: false);
        return file;
    }

    private async Task ImportAsync(string cs, string file)
    {
        await using var provider = ProviderFactory.Create(ProviderName);
        await provider.OpenAsync(cs);
        await new ImportService(provider, verbose: false, batchSize: 1000).ImportAsync(file, clean: true, dryRun: false);

        // The service that created the empty target took a block of ids into the process-wide key cache before the
        // import reset the sequence: an application is stopped while a database is restored under it, this process
        // goes on, so it drops the ids it holds. Without it a sync that adds a scheme (the scheme-filtered file has
        // no UserConfigurationProps) took an id the import had written.
        RedbKeyGeneratorBase.ClearAllCaches();
    }
}
