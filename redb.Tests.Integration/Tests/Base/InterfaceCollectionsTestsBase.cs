using redb.Core;
using redb.Core.Models.Entities;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// A list declared as IEnumerable&lt;T&gt;, ICollection&lt;T&gt; or IList&lt;T&gt; and a dictionary declared as
/// IDictionary&lt;K, V&gt; read back as saved, with a numeric element narrower than the stored one, a nullable element,
/// a class element and an empty list. The sync makes the same structure as for List&lt;T&gt; and the rows are right.
/// </summary>
public abstract class InterfaceCollectionsTestsBase
{
    protected readonly IRedbService Redb;

    protected InterfaceCollectionsTestsBase(IRedbService redb) => Redb = redb;

    private async Task RoundTripAsync<TProps>(TProps props, Func<TProps, object?> value) where TProps : class, new()
    {
        await Redb.SyncSchemeAsync<TProps>();
        var id = await Redb.SaveAsync(new RedbObject<TProps> { name = "iface-" + Guid.NewGuid().ToString("N")[..8], Props = props });
        var loaded = (await Redb.LoadAsync<TProps>(id))!.Props;
        value(loaded).Should().BeEquivalentTo(value(props), o => o.WithStrictOrdering());
    }

    [Fact] public Task IEnumerableOfInt() => RoundTripAsync(new IfaceIEnumerableOfIntProps { Value = new List<int> { 3, -1, 2 } }, p => p.Value);
    [Fact] public Task IEnumerableOfShort() => RoundTripAsync(new IfaceIEnumerableOfShortProps { Value = new List<short> { 3, -1, 2 } }, p => p.Value);
    [Fact] public Task IEnumerableOfByte() => RoundTripAsync(new IfaceIEnumerableOfByteProps { Value = new List<byte> { 3, 1, 255 } }, p => p.Value);
    [Fact] public Task IEnumerableOfFloat() => RoundTripAsync(new IfaceIEnumerableOfFloatProps { Value = new List<float> { 1.5f, -2.25f } }, p => p.Value);
    [Fact] public Task IEnumerableOfDecimal() => RoundTripAsync(new IfaceIEnumerableOfDecimalProps { Value = new List<decimal> { 1.5m, -2.25m, 12345678.901m } }, p => p.Value);
    [Fact] public Task ICollectionOfInt() => RoundTripAsync(new IfaceICollectionOfIntProps { Value = new List<int> { 3, -1, 2 } }, p => p.Value);
    [Fact] public Task ICollectionOfShort() => RoundTripAsync(new IfaceICollectionOfShortProps { Value = new List<short> { 3, -1, 2 } }, p => p.Value);
    [Fact] public Task ICollectionOfByte() => RoundTripAsync(new IfaceICollectionOfByteProps { Value = new List<byte> { 3, 1, 255 } }, p => p.Value);
    [Fact] public Task ICollectionOfFloat() => RoundTripAsync(new IfaceICollectionOfFloatProps { Value = new List<float> { 1.5f, -2.25f } }, p => p.Value);
    [Fact] public Task ICollectionOfDecimal() => RoundTripAsync(new IfaceICollectionOfDecimalProps { Value = new List<decimal> { 1.5m, -2.25m, 12345678.901m } }, p => p.Value);
    [Fact] public Task IListOfInt() => RoundTripAsync(new IfaceIListOfIntProps { Value = new List<int> { 3, -1, 2 } }, p => p.Value);
    [Fact] public Task IListOfShort() => RoundTripAsync(new IfaceIListOfShortProps { Value = new List<short> { 3, -1, 2 } }, p => p.Value);
    [Fact] public Task IListOfByte() => RoundTripAsync(new IfaceIListOfByteProps { Value = new List<byte> { 3, 1, 255 } }, p => p.Value);
    [Fact] public Task IListOfFloat() => RoundTripAsync(new IfaceIListOfFloatProps { Value = new List<float> { 1.5f, -2.25f } }, p => p.Value);
    [Fact] public Task IListOfDecimal() => RoundTripAsync(new IfaceIListOfDecimalProps { Value = new List<decimal> { 1.5m, -2.25m, 12345678.901m } }, p => p.Value);
    [Fact] public Task IDictionaryOfInt() => RoundTripAsync(new IfaceIDictionaryOfIntProps { Value = new Dictionary<string, int> { ["a"] = -1, ["b"] = 2 } }, p => p.Value);
    [Fact] public Task IDictionaryOfShort() => RoundTripAsync(new IfaceIDictionaryOfShortProps { Value = new Dictionary<string, short> { ["a"] = -1, ["b"] = 2 } }, p => p.Value);
    [Fact] public Task IDictionaryOfByte() => RoundTripAsync(new IfaceIDictionaryOfByteProps { Value = new Dictionary<string, byte> { ["a"] = 255, ["b"] = 1 } }, p => p.Value);
    [Fact] public Task IDictionaryOfFloat() => RoundTripAsync(new IfaceIDictionaryOfFloatProps { Value = new Dictionary<string, float> { ["a"] = 1.5f, ["b"] = -2.25f } }, p => p.Value);
    [Fact] public Task IDictionaryOfDecimal() => RoundTripAsync(new IfaceIDictionaryOfDecimalProps { Value = new Dictionary<string, decimal> { ["a"] = 1.5m, ["b"] = -2.25m } }, p => p.Value);

    [Fact] public Task IListOfNullableInt_KeepsTheNull() => RoundTripAsync(new IfaceIListOfNullableIntProps { Value = new List<int?> { 1, null, 3 } }, p => p.Value);
    [Fact] public Task IListOfInt_Empty() => RoundTripAsync(new IfaceIListOfIntProps { Value = new List<int>() }, p => p.Value);
    [Fact] public Task IEnumerableOfShort_Empty() => RoundTripAsync(new IfaceIEnumerableOfShortProps { Value = new List<short>() }, p => p.Value);

    [Fact] public Task IListOfClass() => RoundTripAsync(new IfaceIListOfClassProps { Value = new List<IfaceItem> { new() { Name = "a", Count = 1 }, new() { Name = "b", Count = 2 } } }, p => p.Value);
    [Fact] public Task ICollectionOfClass() => RoundTripAsync(new IfaceICollectionOfClassProps { Value = new List<IfaceItem> { new() { Name = "a", Count = 1 } } }, p => p.Value);
    [Fact] public Task IEnumerableOfClass() => RoundTripAsync(new IfaceIEnumerableOfClassProps { Value = new List<IfaceItem> { new() { Name = "a", Count = 1 } } }, p => p.Value);

    private async Task ReferencesReadBackAsync<TProps>(Func<List<RedbObject<IfaceItem>>, TProps> make,
        Func<TProps, IEnumerable<RedbObject<IfaceItem>>?> value) where TProps : class, new()
    {
        await Redb.SyncSchemeAsync<IfaceItem>();
        await Redb.SyncSchemeAsync<TProps>();
        var a = new RedbObject<IfaceItem> { name = "iface-ref-a", Props = new() { Name = "a", Count = 1 } };
        var b = new RedbObject<IfaceItem> { name = "iface-ref-b", Props = new() { Name = "b", Count = 2 } };
        await Redb.SaveAsync(a);
        await Redb.SaveAsync(b);

        var id = await Redb.SaveAsync(new RedbObject<TProps> { name = "iface-" + Guid.NewGuid().ToString("N")[..8], Props = make([a, b]) });
        var loaded = value((await Redb.LoadAsync<TProps>(id))!.Props)!.ToList();

        loaded.Select(r => r.id).Should().Equal(a.id, b.id);
        loaded.Select(r => r.Props?.Name).Should().Equal("a", "b");
    }

    [Fact]
    public Task IListOfReference() => ReferencesReadBackAsync(l => new IfaceIListOfReferenceProps { Value = l }, p => p.Value);

    [Fact]
    public Task IEnumerableOfReference() => ReferencesReadBackAsync(l => new IfaceIEnumerableOfReferenceProps { Value = l }, p => p.Value);
}
