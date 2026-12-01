using redb.Core;
using redb.Core.Models.Contracts;
using redb.Core.Models.Entities;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// A dictionary reads back with its entries in the order of their keys, at the top level and inside an element of an
/// array of classes, by a load and by a query, the same on every provider. The entries came in the order of the rows
/// of the read in Pro (which moved between reads and between its planner modes) and of the JSON the free modules built:
/// by key length on PostgreSQL, by the collation of the key text on SQL Server (Zulu after zeta). SQLite Free already
/// listed them by key.
/// </summary>
public abstract class DictionaryOrderTestsBase
{
    protected readonly IRedbService Redb;

    protected DictionaryOrderTestsBase(IRedbService redb) => Redb = redb;

    private static readonly string[] TopKeys = ["zeta", "alpha", "mu", "beta", "omega", "kappa", "Zulu"];
    private static readonly int[] NumberKeys = [10, 2, -3, 100, 0, 21];
    private static readonly string[] LabelKeys = ["z", "a", "m", "b", "y", "c"];

    private static DictionaryOrderProps Sample(string tag, int n) => new()
    {
        Tag = tag,
        Top = TopKeys.Select((k, i) => (k, i)).ToDictionary(e => e.k, e => e.i + n),
        Numbered = NumberKeys.ToDictionary(k => k, k => $"{k}-{n}"),
        Rows =
        [
            new() { Name = "r0", Labels = LabelKeys.ToDictionary(k => k, k => k + n) },
            new() { Name = "r1", Labels = LabelKeys.Reverse().ToDictionary(k => k, k => k + n) },
        ]
    };

    private static void AssertKeyOrder(DictionaryOrderProps props, int n)
    {
        props.Top!.Keys.Should().Equal(TopKeys.Order(StringComparer.Ordinal));
        props.Top.Should().BeEquivalentTo(Sample(props.Tag, n).Top);
        props.Numbered!.Keys.Should().Equal(NumberKeys.Order());
        props.Rows![0].Labels!.Keys.Should().Equal(LabelKeys.Order(StringComparer.Ordinal));
        props.Rows![1].Labels!.Keys.Should().Equal(LabelKeys.Order(StringComparer.Ordinal));
    }

    [Fact]
    public async Task Dictionary_ReadsBackInTheOrderOfItsKeys()
    {
        await Redb.SyncSchemeAsync<DictionaryOrderProps>();
        var tag = "dor-" + Guid.NewGuid().ToString("N")[..8];
        var objects = Enumerable.Range(0, 5)
            .Select(n => (IRedbObject)new RedbObject<DictionaryOrderProps> { name = $"{tag}-{n}", Props = Sample(tag, n) })
            .ToList();
        await Redb.SaveAsync(objects);

        for (var n = 0; n < objects.Count; n++)
            AssertKeyOrder((await Redb.LoadAsync<DictionaryOrderProps>(objects[n].Id))!.Props, n);

        var queried = await Redb.Query<DictionaryOrderProps>().Where(p => p.Tag == tag).ToListAsync();
        queried.Should().HaveCount(objects.Count);
        foreach (var o in queried)
            AssertKeyOrder(o.Props, int.Parse(o.name[(tag.Length + 1)..]));
    }
}
