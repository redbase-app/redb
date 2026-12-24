using redb.Core;
using redb.Core.Models.Configuration;
using redb.Core.Models.Entities;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// The hash of the head of a list of list items follows its items: a changed list is written under every strategy
/// the provider has (the Pro wrappers add ChangeTracking), and two different lists under one unique key do not clash.
/// </summary>
public abstract class ListItemHeadHashTestsBase
{
    protected readonly IRedbService Redb;

    protected ListItemHeadHashTestsBase(IRedbService redb) => Redb = redb;

    private async Task<List<RedbListItem>> ItemsAsync()
    {
        var tag = "lih-" + Guid.NewGuid().ToString("N")[..8];
        return await Redb.ListProvider.AddItemsAsync(await Redb.ListProvider.SaveListAsync(RedbList.Create(tag, tag)),
            new[] { "a", "b", "c" });
    }

    [Fact]
    public async Task UniqueListsOfDifferentItems_DoNotClash()
    {
        await Redb.SyncSchemeAsync<ListItemHeadUniqueProps>();
        var items = await ItemsAsync();
        await Redb.SaveAsync(new RedbObject<ListItemHeadUniqueProps> { name = "lih-u1", Props = new() { Roles = [items[0]] } });

        await FluentActions.Awaiting(() => Redb.SaveAsync(
                new RedbObject<ListItemHeadUniqueProps> { name = "lih-u2", Props = new() { Roles = [items[1]] } }))
            .Should().NotThrowAsync("a list of other items is another key");
    }

    [Fact]
    public Task ChangedList_IsWritten_DeleteInsert() => ChangedListIsWrittenAsync(PropsSaveStrategy.DeleteInsert);

    /// <summary>A changed list, saved under <paramref name="strategy"/>, is what the next load gives.</summary>
    protected async Task ChangedListIsWrittenAsync(PropsSaveStrategy strategy)
    {
        var saving = Redb.Configuration.PropsSaveStrategy;
        Redb.Configuration.PropsSaveStrategy = strategy;
        try
        {
            await Redb.SyncSchemeAsync<ListItemHeadPlainProps>();
            var items = await ItemsAsync();
            var id = await Redb.SaveAsync(new RedbObject<ListItemHeadPlainProps>
                { name = "lih-plain", Props = new() { Name = "n", Roles = [items[0]] } });

            var loaded = await Redb.LoadAsync<ListItemHeadPlainProps>(id);
            loaded!.Props.Roles = [items[1]];
            await Redb.SaveAsync(loaded);
            (await Redb.LoadAsync<ListItemHeadPlainProps>(id))!.Props.Roles!.Select(r => r.Id).Should()
                .Equal(new[] { items[1].Id }, "the item replaced is written");

            var again = await Redb.LoadAsync<ListItemHeadPlainProps>(id);
            again!.Props.Roles = [items[1], items[2]];
            await Redb.SaveAsync(again);
            (await Redb.LoadAsync<ListItemHeadPlainProps>(id))!.Props.Roles!.Select(r => r.Id).Should()
                .Equal(new[] { items[1].Id, items[2].Id }, "the item added is written");
        }
        finally
        {
            Redb.Configuration.PropsSaveStrategy = saving;
        }
    }
}
