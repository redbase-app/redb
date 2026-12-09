using Microsoft.Extensions.DependencyInjection;
using redb.Core;
using redb.Core.Models.Entities;
using redb.Core.Query.Aggregation;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// A whole collection field is one key, the same on every path and every engine: the collection as JSON text, a list
/// as an array of its elements in index order, a dictionary as an object of its entries in key order. GroupBy,
/// DistinctBy, OrderBy and a window read that one key, and sort it by its text compared by code point. The key a
/// caller reads back from a group is the collection itself.
/// </summary>
public abstract class CollectionGroupKeyValueTestsBase : IAsyncLifetime
{
    private readonly IServiceProvider _services;
    private string _clearSql = "";

    protected CollectionGroupKeyValueTestsBase(IServiceProvider services) => _services = services;

    // The two schemes are shared with CollectionGroupKeyTestsBase; every object in them is removed before and after
    // each test.
    public async Task InitializeAsync()
    {
        await using var scope = _services.CreateAsyncScope();
        var redb = scope.ServiceProvider.GetRequiredService<IRedbService>();
        var lists = await redb.SyncSchemeAsync<CollectionGroupKeyProps>();
        var dictionaries = await redb.SyncSchemeAsync<CollectionGroupKeyDictProps>();
        _clearSql = $"DELETE FROM _objects WHERE _id_scheme IN ({lists.Id}, {dictionaries.Id})";
        await redb.Context.ExecuteAsync(_clearSql);
    }

    public async Task DisposeAsync()
    {
        await using var scope = _services.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<IRedbService>().Context.ExecuteAsync(_clearSql);
    }

    private static CollectionGroupKeyProps List(int mark, params string[] tags) => new() { Label = "x", Mark = mark, Tags = tags.ToList() };

    private static CollectionGroupKeyDictProps Dict(int mark, params (string Key, string Value)[] entries)
        => new() { Label = "x", Mark = mark, Codes = entries.ToDictionary(e => e.Key, e => e.Value) };

    // Marks: 1 - t3,t1,t2 twice; 2 - the same elements in another order; 3 - elements with a comma, a quote, a backslash
    // and a digit-only text, which a joined or naively split key would lose or retype.
    private static readonly (int Mark, string[] Tags)[] Lists =
    {
        (1, new[] { "t3", "t1", "t2" }), (1, new[] { "t3", "t1", "t2" }), (2, new[] { "t1", "t2", "t3" }),
        (3, new[] { "a,b", "c\"d", "e\\f", "10" }),
    };

    private static async Task SeedListsAsync(IRedbService redb)
        => await redb.AddNewObjectsAsync(Lists.Select((l, i) =>
            new RedbObject<CollectionGroupKeyProps> { Name = $"n{i}", Props = List(l.Mark, l.Tags) }).ToArray());

    private static void ShouldBeListKeys(IEnumerable<(List<string>? Key, int Count)> rows)
    {
        var list = rows.ToList();
        list.Should().HaveCount(3);
        list.Should().ContainSingle(r => r.Count == 2).Which.Key.Should().Equal("t3", "t1", "t2");
        list.Where(r => r.Count == 1).Select(r => r.Key).Should().BeEquivalentTo(
            new[] { new List<string> { "t1", "t2", "t3" }, new List<string> { "a,b", "c\"d", "e\\f", "10" } });
    }

    [Fact]
    public async Task Key_OfAGroupByAWholeList_IsTheListInIndexOrder()
    {
        await using var scope = _services.CreateAsyncScope();
        var redb = scope.ServiceProvider.GetRequiredService<IRedbService>();
        await SeedListsAsync(redb);

        var rows = await redb.Query<CollectionGroupKeyProps>().GroupBy(x => x.Tags)
            .SelectAsync(g => new { g.Key, Count = Agg.Count(g) });
        ShouldBeListKeys(rows.Select(r => (r.Key, r.Count)));

        var filtered = await redb.Query<CollectionGroupKeyProps>().Where(x => x.Label == "x").GroupBy(x => x.Tags)
            .SelectAsync(g => new { g.Key, Count = Agg.Count(g) });
        ShouldBeListKeys(filtered.Select(r => (r.Key, r.Count)));
    }

    [Fact]
    public async Task Key_OfAGroupByAWholeList_InATree_IsTheListInIndexOrder_AndSortAndDistinctReadIt()
    {
        await using var scope = _services.CreateAsyncScope();
        var redb = scope.ServiceProvider.GetRequiredService<IRedbService>();
        var root = new TreeRedbObject<CollectionGroupKeyProps> { name = "root", Props = List(0, "r") };
        root.id = await redb.SaveAsync(root);
        for (var i = 0; i < Lists.Length; i++)
            await redb.CreateChildAsync(new TreeRedbObject<CollectionGroupKeyProps> { name = $"n{i}", Props = List(Lists[i].Mark, Lists[i].Tags) }, root);

        var rows = await redb.TreeQuery<CollectionGroupKeyProps>(root.id).GroupBy(x => x.Tags)
            .SelectAsync(g => new { g.Key, Count = Agg.Count(g) });
        ShouldBeListKeys(rows.Select(r => (r.Key, r.Count)));

        var ordered = await redb.TreeQuery<CollectionGroupKeyProps>(root.id).OrderBy(x => x.Tags).ThenByRedb(o => o.Id).ToListAsync();
        ordered.Select(o => o.Props.Mark).Should().Equal(new[] { 3, 2, 1, 1 },
            "the tree query reads the descendants of the root; [\"a,b\",...] < [\"t1\",...] < [\"t3\",...] by code point");
        (await redb.TreeQuery<CollectionGroupKeyProps>(root.id).DistinctBy(x => x.Tags).ToListAsync()).Should().HaveCount(3);
    }

    [Fact]
    public async Task Key_AsAnArrayAndInsideACompositeKey_IsTheCollection()
    {
        await using var scope = _services.CreateAsyncScope();
        var redb = scope.ServiceProvider.GetRequiredService<IRedbService>();
        await redb.AddNewObjectsAsync(new[]
        {
            new RedbObject<CollectionGroupKeyProps> { Name = "a", Props = new() { Label = "x", Numbers = new[] { 10, 2 } } },
            new RedbObject<CollectionGroupKeyProps> { Name = "b", Props = new() { Label = "y", Numbers = new[] { 10, 2 } } },
            new RedbObject<CollectionGroupKeyProps> { Name = "c", Props = new() { Label = "x", Numbers = new[] { 2, 10 } } },
        });

        var byArray = await redb.Query<CollectionGroupKeyProps>().GroupBy(x => x.Numbers)
            .SelectAsync(g => new { g.Key, Count = Agg.Count(g) });
        byArray.Should().HaveCount(2);
        byArray.Single(r => r.Count == 2).Key.Should().Equal(10, 2);
        byArray.Single(r => r.Count == 1).Key.Should().Equal(2, 10);

        var composite = await redb.Query<CollectionGroupKeyProps>().GroupBy(x => new { x.Numbers, x.Label })
            .SelectAsync(g => new { g.Key, Count = Agg.Count(g) });
        composite.Should().HaveCount(3);
        composite.Select(r => (string.Join(",", r.Key.Numbers!), r.Key.Label)).Should()
            .BeEquivalentTo(new[] { ("10,2", "x"), ("10,2", "y"), ("2,10", "x") });
    }

    [Fact]
    public async Task OrderBy_OverAWholeList_SortsByTheFoldedTextOnEveryEngine()
    {
        await using var scope = _services.CreateAsyncScope();
        var redb = scope.ServiceProvider.GetRequiredService<IRedbService>();
        // As text: [10] < [9,1] < [9]; element by element it would be [9] < [9,1] < [10].
        await redb.SaveAsync(new RedbObject<CollectionGroupKeyProps> { Name = "nine", Props = new() { Label = "x", Numbers = new[] { 9 } } });
        await redb.SaveAsync(new RedbObject<CollectionGroupKeyProps> { Name = "ten", Props = new() { Label = "x", Numbers = new[] { 10 } } });
        await redb.SaveAsync(new RedbObject<CollectionGroupKeyProps> { Name = "nine-one", Props = new() { Label = "x", Numbers = new[] { 9, 1 } } });

        (await redb.Query<CollectionGroupKeyProps>().OrderBy(x => x.Numbers).ToListAsync())
            .Select(o => o.Name).Should().Equal("ten", "nine-one", "nine");
        (await redb.Query<CollectionGroupKeyProps>().Where(x => x.Label == "x").OrderByDescending(x => x.Numbers).ToListAsync())
            .Select(o => o.Name).Should().Equal("nine", "nine-one", "ten");
        (await redb.Query<CollectionGroupKeyProps>().DistinctBy(x => x.Numbers).OrderBy(x => x.Numbers).ToListAsync())
            .Select(o => o.Name).Should().Equal("ten", "nine-one", "nine");
    }

    [Fact]
    public async Task EmptyAndMissingList_AreDifferentKeys()
    {
        await using var scope = _services.CreateAsyncScope();
        var redb = scope.ServiceProvider.GetRequiredService<IRedbService>();
        // An empty list folds to [] and its key is an empty list; a missing list folds to NULL and its key is null.
        await redb.SaveAsync(new RedbObject<CollectionGroupKeyProps> { Name = "e1", Props = new() { Label = "x", Mark = 1, Tags = new() } });
        await redb.SaveAsync(new RedbObject<CollectionGroupKeyProps> { Name = "e2", Props = new() { Label = "x", Mark = 1, Tags = new() } });
        await redb.SaveAsync(new RedbObject<CollectionGroupKeyProps> { Name = "m", Props = new() { Label = "x", Mark = 2, Tags = null } });
        await redb.SaveAsync(new RedbObject<CollectionGroupKeyProps> { Name = "a", Props = List(3, "a") });

        var rows = await redb.Query<CollectionGroupKeyProps>().GroupBy(x => x.Tags)
            .SelectAsync(g => new { g.Key, Count = Agg.Count(g), Mark = Agg.Max(g, x => x.Mark) });
        rows.Should().HaveCount(3);
        rows.Single(r => r.Mark == 1).Key.Should().NotBeNull().And.BeEmpty();
        rows.Single(r => r.Mark == 1).Count.Should().Be(2);
        rows.Single(r => r.Mark == 2).Key.Should().BeNull();
        rows.Single(r => r.Mark == 3).Key.Should().Equal("a");

        (await redb.Query<CollectionGroupKeyProps>().DistinctBy(x => x.Tags).ToListAsync()).Should().HaveCount(3);
        // NULL first, then ["a"] before [] by code point ('"' before ']').
        (await redb.Query<CollectionGroupKeyProps>().OrderBy(x => x.Tags).ThenByRedb(o => o.Id).ToListAsync())
            .Select(o => o.Name).Should().Equal("m", "a", "e1", "e2");
    }

    [Fact]
    public async Task Key_OfAGroupByAWholeDictionary_IsTheDictionary()
    {
        await using var scope = _services.CreateAsyncScope();
        var redb = scope.ServiceProvider.GetRequiredService<IRedbService>();
        await redb.SaveAsync(new RedbObject<CollectionGroupKeyDictProps> { Name = "h", Props = Dict(1, ("b", "1"), ("a", "2")) });
        await redb.SaveAsync(new RedbObject<CollectionGroupKeyDictProps> { Name = "k", Props = Dict(1, ("a", "2"), ("b", "1")) });
        await redb.SaveAsync(new RedbObject<CollectionGroupKeyDictProps> { Name = "i", Props = Dict(2, ("a", "1"), ("b", "2")) });

        var rows = await redb.Query<CollectionGroupKeyDictProps>().GroupBy(x => x.Codes)
            .SelectAsync(g => new { g.Key, Count = Agg.Count(g) });
        rows.Should().HaveCount(2);
        rows.Single(r => r.Count == 2).Key.Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "2", ["b"] = "1" });
        rows.Single(r => r.Count == 1).Key.Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "1", ["b"] = "2" });
    }

    [Fact]
    public async Task Dictionaries_WithEqualValuesUnderDifferentKeys_AreDifferentGroupsAndDistinctKeys()
    {
        await using var scope = _services.CreateAsyncScope();
        var redb = scope.ServiceProvider.GetRequiredService<IRedbService>();
        await redb.SaveAsync(new RedbObject<CollectionGroupKeyDictProps> { Name = "ab", Props = Dict(1, ("a", "1"), ("b", "2")) });
        await redb.SaveAsync(new RedbObject<CollectionGroupKeyDictProps> { Name = "xy", Props = Dict(2, ("x", "1"), ("y", "2")) });

        var rows = await redb.Query<CollectionGroupKeyDictProps>().GroupBy(x => x.Codes)
            .SelectAsync(g => new { g.Key, Count = Agg.Count(g) });
        rows.Should().HaveCount(2);
        rows.Select(r => string.Join(",", r.Key!.OrderBy(e => e.Key).Select(e => $"{e.Key}={e.Value}")))
            .Should().BeEquivalentTo("a=1,b=2", "x=1,y=2");

        (await redb.Query<CollectionGroupKeyDictProps>().DistinctBy(x => x.Codes).ToListAsync()).Should().HaveCount(2);
        // Entries in key order, compared as text: {"a":...} before {"x":...}.
        (await redb.Query<CollectionGroupKeyDictProps>().OrderByDescending(x => x.Codes).ToListAsync())
            .Select(o => o.Name).Should().Equal("xy", "ab");
    }

    [Fact]
    public async Task Window_PartitionedByAWholeList_ReadsTheSameKey()
    {
        await using var scope = _services.CreateAsyncScope();
        var redb = scope.ServiceProvider.GetRequiredService<IRedbService>();
        await SeedListsAsync(redb);

        var rows = await redb.Query<CollectionGroupKeyProps>()
            .WithWindow(w => w.PartitionBy(x => x.Tags).OrderBy(x => x.Mark))
            .SelectAsync(x => new { x.Props.Mark, N = Win.RowNumber() });
        rows.GroupBy(r => r.Mark).ToDictionary(g => g.Key, g => g.Max(r => r.N)).Should()
            .BeEquivalentTo(new Dictionary<int, long> { [1] = 2, [2] = 1, [3] = 1 });
    }

    [Fact]
    public async Task Key_OfAListOfDatesOrFlags_ReadsBackItsValues()
    {
        await using var scope = _services.CreateAsyncScope();
        var redb = scope.ServiceProvider.GetRequiredService<IRedbService>();
        var early = new DateTime(2026, 1, 2, 3, 4, 5, 6, DateTimeKind.Utc);
        var late = new DateTime(2026, 7, 8, 9, 10, 11, 120, DateTimeKind.Utc);
        await redb.AddNewObjectsAsync(new[]
        {
            new RedbObject<CollectionGroupKeyProps> { Name = "a", Props = new() { Days = new() { late, early }, Flags = new() { true, false } } },
            new RedbObject<CollectionGroupKeyProps> { Name = "b", Props = new() { Days = new() { late, early }, Flags = new() { false, true } } },
        });

        var byDays = await redb.Query<CollectionGroupKeyProps>().GroupBy(x => x.Days)
            .SelectAsync(g => new { g.Key, Count = Agg.Count(g) });
        byDays.Should().ContainSingle().Which.Count.Should().Be(2);
        byDays[0].Key.Should().Equal(late, early);

        var byFlags = await redb.Query<CollectionGroupKeyProps>().GroupBy(x => x.Flags)
            .SelectAsync(g => new { g.Key, Count = Agg.Count(g) });
        byFlags.Select(r => string.Join(",", r.Key!)).Should().BeEquivalentTo("True,False", "False,True");
    }
}
