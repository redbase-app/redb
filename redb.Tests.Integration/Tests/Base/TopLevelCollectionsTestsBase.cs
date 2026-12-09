using System.Collections.ObjectModel;
using redb.Core;
using redb.Core.Exceptions;
using redb.Core.Models.Contracts;
using redb.Core.Models.Entities;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// Collection types at the top of a property. HashSet, ISet, ObservableCollection, Queue, Stack, IReadOnlyList,
/// SortedDictionary and IReadOnlyDictionary were stored as one text value holding the name of the type, and the object
/// could not be loaded. Now the scheme sync refuses such a property before it writes anything, naming the class, the
/// property, its type and the supported collection types; a save against a scheme synced before the refusal existed
/// refuses the same way before any row is written. The supported shapes read back as saved.
/// </summary>
public abstract class TopLevelCollectionsTestsBase
{
    protected readonly IRedbService Redb;

    protected TopLevelCollectionsTestsBase(IRedbService redb) => Redb = redb;

    private async Task SyncIsRefusedAsync<TProps>(string owner, string property, string typeName) where TProps : class, new()
    {
        var act = () => Redb.SyncSchemeAsync<TProps>();

        var refusal = (await act.Should().ThrowAsync<RedbUnsupportedCollectionException>()).Which;
        refusal.OwnerName.Should().Be(owner);
        refusal.PropertyName.Should().Be(property);
        refusal.PropertyTypeName.Should().Be(typeName);
        refusal.Message.Should().Contain(RedbUnsupportedCollectionException.SupportedTypes);

        var schemes = await Redb.Context.ExecuteScalarAsync<long>(
            $"SELECT COUNT(*) FROM _schemes WHERE _name = '{typeof(TProps).FullName}'");
        schemes.Should().Be(0, "the sync refuses before it writes the scheme row");
    }

    [Fact] public Task HashSet_SyncIsRefused() => SyncIsRefusedAsync<TopHashSetProps>("TopHashSetProps", "Value", "HashSet<Int32>");
    [Fact] public Task ISet_SyncIsRefused() => SyncIsRefusedAsync<TopISetProps>("TopISetProps", "Value", "ISet<Int32>");
    [Fact] public Task ObservableCollection_SyncIsRefused() => SyncIsRefusedAsync<TopObservableCollectionProps>("TopObservableCollectionProps", "Value", "ObservableCollection<Int32>");
    [Fact] public Task Queue_SyncIsRefused() => SyncIsRefusedAsync<TopQueueProps>("TopQueueProps", "Value", "Queue<Int32>");
    [Fact] public Task Stack_SyncIsRefused() => SyncIsRefusedAsync<TopStackProps>("TopStackProps", "Value", "Stack<Int32>");
    [Fact] public Task IReadOnlyList_SyncIsRefused() => SyncIsRefusedAsync<TopIReadOnlyListProps>("TopIReadOnlyListProps", "Value", "IReadOnlyList<Int32>");
    [Fact] public Task SortedDictionary_SyncIsRefused() => SyncIsRefusedAsync<TopSortedDictionaryProps>("TopSortedDictionaryProps", "Value", "SortedDictionary<String, Int32>");
    [Fact] public Task IReadOnlyDictionary_SyncIsRefused() => SyncIsRefusedAsync<TopIReadOnlyDictionaryProps>("TopIReadOnlyDictionaryProps", "Value", "IReadOnlyDictionary<String, Int32>");

    [Fact]
    public Task HashSetInsideAClassElement_SyncIsRefused_NamingTheElementClass()
        => SyncIsRefusedAsync<TopHashSetInElementProps>("TopHashSetHolder", "Tags", "HashSet<Int32>");

    // --- supported shapes, pinned ---

    private async Task AssertRoundTripAsync<TProps>(TProps props, Func<TProps, object?> value) where TProps : class, new()
    {
        await Redb.SyncSchemeAsync<TProps>();
        var id = await Redb.SaveAsync(new RedbObject<TProps> { name = "top-" + Guid.NewGuid().ToString("N")[..8], Props = props });
        var loaded = (await Redb.LoadAsync<TProps>(id))!.Props;
        value(loaded).Should().BeEquivalentTo(value(props));
    }

    [Fact] public Task ListOfInt_RoundTrips() => AssertRoundTripAsync(new TopListOfIntProps { Value = [3, 1, 2] }, p => p.Value);
    [Fact] public Task IEnumerableOfLong_RoundTrips() => AssertRoundTripAsync(new TopIEnumerableOfLongProps { Value = new List<long> { 3, 1, 2 } }, p => p.Value);
    [Fact] public Task IEnumerableOfString_RoundTrips() => AssertRoundTripAsync(new TopIEnumerableOfStringProps { Value = new List<string> { "c", "a" } }, p => p.Value);
    [Fact] public Task ICollectionOfString_RoundTrips() => AssertRoundTripAsync(new TopICollectionOfStringProps { Value = new List<string> { "c", "a" } }, p => p.Value);
    [Fact] public Task IDictionary_RoundTrips() => AssertRoundTripAsync(new TopIDictionaryProps { Value = new Dictionary<string, int> { ["b"] = 2, ["a"] = 1 } }, p => p.Value);

    // --- save against a scheme synced before the refusal existed ---

    private async Task SaveIsRefusedAsync<TShape, TProps>(TProps props, string property, string found)
        where TShape : class, new() where TProps : class, new()
    {
        var scheme = await Redb.SyncSchemeAsync<TShape>();
        var name = "top-guard-" + Guid.NewGuid().ToString("N")[..8];
        var obj = new RedbObject<TProps> { name = name, Props = props };
        ((IRedbObject)obj).SchemeId = scheme.Id;

        var act = () => Redb.SaveAsync(obj);

        var refusal = (await act.Should().ThrowAsync<RedbUnsupportedCollectionException>()).Which;
        refusal.PropertyName.Should().Be(property);
        refusal.PropertyTypeName.Should().Be(found);
        var objects = await Redb.Context.ExecuteScalarAsync<long>($"SELECT COUNT(*) FROM _objects WHERE _name = '{name}'");
        objects.Should().Be(0, "the save refuses while the value rows are built, before anything is written");
    }

    [Fact]
    public Task HashSet_OnASchemeSyncedBefore_SaveIsRefused()
        => SaveIsRefusedAsync<TopSaveGuardStringShape, TopHashSetProps>(new() { Value = [1, 2] }, "Value", "HashSet<Int32>");

    [Fact]
    public Task SortedDictionary_OnASchemeSyncedBefore_SaveIsRefused()
        => SaveIsRefusedAsync<TopSaveGuardStringShape, TopSortedDictionaryProps>(
            new() { Value = new() { ["a"] = 1 } }, "Value", "SortedDictionary<String, Int32>");

    [Fact]
    public Task HashSetInsideAClassElement_OnASchemeSyncedBefore_SaveIsRefused()
        => SaveIsRefusedAsync<TopSaveGuardElementShape, TopHashSetInElementProps>(
            new() { Items = [new TopHashSetHolder { Label = "a", Tags = [1] }] }, "Tags", "HashSet<Int32>");
}
