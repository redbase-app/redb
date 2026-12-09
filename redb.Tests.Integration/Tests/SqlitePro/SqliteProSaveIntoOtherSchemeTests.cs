using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using redb.Core;
using redb.Core.Attributes;
using redb.Core.Exceptions;
using redb.Core.Models.Entities;
using redb.Core.Pro.Extensions;
using redb.SQLite.Pro.Extensions;

namespace redb.Tests.Integration.Tests.SqlitePro;

[RedbScheme("Save: other scheme probe A", Name = "save_other_scheme_probe_a")]
public class SaveOtherSchemeAProps
{
    public string? Title { get; set; }
}

[RedbScheme("Save: other scheme probe B", Name = "save_other_scheme_probe_b")]
public class SaveOtherSchemeBProps
{
    public string? Label { get; set; }
    public long Amount { get; set; }
}

/// <summary>
/// A save of <c>RedbObject&lt;A&gt;</c> under the id of an existing object of scheme B kept the object in scheme B,
/// deleted its values and wrote the values of A's fields into it: B's values were gone and nothing reported it. The
/// save is refused before anything is written, and so is a save over an object in the trash.
/// </summary>
public class SqliteProSaveIntoOtherSchemeTests
{
    private const string Cs = "Data Source=redb_tests_save_other_scheme_pro.db";

    private static async Task<(ServiceProvider Provider, IRedbService Redb)> StartAsync()
    {
        var services = new ServiceCollection();
        services.AddLogging(b => b.SetMinimumLevel(LogLevel.Warning));
        services.AddRedbPro(options => options.UseSqlite(Cs));
        var provider = services.BuildServiceProvider();
        var redb = provider.GetRequiredService<IRedbService>();
        await redb.InitializeAsync(ensureCreated: true);
        await redb.SyncSchemeAsync<SaveOtherSchemeAProps>();
        await redb.SyncSchemeAsync<SaveOtherSchemeBProps>();
        return (provider, redb);
    }

    [Fact]
    public async Task SaveUnderTheIdOfAnObjectOfAnotherScheme_IsRefused_AndKeepsItsValues()
    {
        Fixtures.SqliteTestSupport.DeleteDbFiles(Cs);
        var (provider, redb) = await StartAsync();
        await using var _ = provider;
        var id = await redb.SaveAsync(new RedbObject<SaveOtherSchemeBProps>
            { name = "b", Props = new SaveOtherSchemeBProps { Label = "kept", Amount = 42 } });

        var act = () => redb.SaveAsync(new RedbObject<SaveOtherSchemeAProps>
            { id = id, name = "a", Props = new SaveOtherSchemeAProps { Title = "intruder" } });

        await act.Should().ThrowAsync<RedbSchemeMismatchException>();
        var b = await redb.LoadAsync<SaveOtherSchemeBProps>(id);
        b.Should().NotBeNull();
        b!.name.Should().Be("b");
        b.Props.Label.Should().Be("kept");
        b.Props.Amount.Should().Be(42);
    }

    [Fact]
    public async Task SaveUnderTheIdOfATrashedObject_IsRefused()
    {
        Fixtures.SqliteTestSupport.DeleteDbFiles(Cs);
        var (provider, redb) = await StartAsync();
        await using var _ = provider;
        var id = await redb.SaveAsync(new RedbObject<SaveOtherSchemeAProps>
            { name = "a", Props = new SaveOtherSchemeAProps { Title = "trashed" } });
        await redb.SoftDeleteAsync(new[] { id }); // marks the object for deletion: its scheme becomes the trash scheme

        var act = () => redb.SaveAsync(new RedbObject<SaveOtherSchemeAProps>
            { id = id, name = "a", Props = new SaveOtherSchemeAProps { Title = "back" } });

        await act.Should().ThrowAsync<RedbSchemeMismatchException>();
    }
}
