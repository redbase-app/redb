using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using redb.Core;
using redb.Core.Attributes;
using redb.Core.Models.Entities;
using redb.Core.Pro.Extensions;
using redb.SQLite.Pro.Extensions;

namespace redb.Tests.Integration.Tests.SqlitePro;

/// <summary>A class with an indexer, used as a nested Props class.</summary>
public class IndexedPart
{
    private readonly Dictionary<string, string> _extra = new();

    public string? Code { get; set; }

    public string this[string key]
    {
        get => _extra.TryGetValue(key, out var v) ? v : "";
        set => _extra[key] = value;
    }
}

[RedbScheme("Save: props with an indexer", Name = "props_indexer_probe")]
public class PropsWithIndexer
{
    private readonly Dictionary<string, string> _extra = new();

    public string? Title { get; set; }

    public IndexedPart? Part { get; set; }

    public string this[string key]
    {
        get => _extra.TryGetValue(key, out var v) ? v : "";
        set => _extra[key] = value;
    }
}

/// <summary>
/// An indexer is not a field: the scheme sync and the value writer skip it. The object hash called its getter without
/// an index and the save failed with <see cref="System.Reflection.TargetParameterCountException"/>, so a Props class
/// with an indexer (at the top or in a nested class) could not be saved at all. It saves its properties; the indexer
/// is not stored.
/// </summary>
public class SqliteProIndexerPropsTests
{
    private const string Cs = "Data Source=redb_tests_props_indexer_pro.db";

    [Fact]
    public async Task PropsClassWithAnIndexer_SavesItsProperties_AndTheIndexerIsNotStored()
    {
        Fixtures.SqliteTestSupport.DeleteDbFiles(Cs);
        var services = new ServiceCollection();
        services.AddLogging(b => b.SetMinimumLevel(LogLevel.Warning));
        services.AddRedbPro(options => options.UseSqlite(Cs));
        await using var provider = services.BuildServiceProvider();
        var redb = provider.GetRequiredService<IRedbService>();
        await redb.InitializeAsync(ensureCreated: true);
        await redb.SyncSchemeAsync<PropsWithIndexer>();

        var props = new PropsWithIndexer { Title = "t", Part = new IndexedPart { Code = "c" } };
        props["a"] = "x";
        props.Part["b"] = "y";

        var id = await redb.SaveAsync(new RedbObject<PropsWithIndexer> { name = "i", Props = props });

        var loaded = await redb.LoadAsync<PropsWithIndexer>(id);
        loaded.Should().NotBeNull();
        loaded!.Props.Title.Should().Be("t");
        loaded.Props.Part!.Code.Should().Be("c");
        loaded.Props["a"].Should().BeEmpty("an indexer is not a field and is not stored");
        loaded.Props.Part["b"].Should().BeEmpty();

        loaded.Props.Title = "t2";
        (await redb.SaveAsync(loaded)).Should().Be(id);
        (await redb.LoadAsync<PropsWithIndexer>(id))!.Props.Title.Should().Be("t2");
    }
}
