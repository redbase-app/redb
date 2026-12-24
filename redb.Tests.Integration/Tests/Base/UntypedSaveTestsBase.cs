using redb.Core;
using redb.Core.Attributes;
using redb.Core.Models.Configuration;
using redb.Core.Models.Entities;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// A stored object saved as a <see cref="RedbObject"/> without Props, as a process that lacks the class loads it and
/// saves it back after a rename: the save writes the header only. Before, it deleted every value of the object and its
/// unique keys with them.
/// </summary>
public abstract class UntypedSaveTestsBase
{
    protected readonly IRedbService Redb;

    protected UntypedSaveTestsBase(IRedbService redb) => Redb = redb;

    public class UntypedSaveProps
    {
        [RedbUnique] public string Code { get; set; } = "";
        public List<string> Labels { get; set; } = [];
    }

    private async Task WithStrategy(PropsSaveStrategy strategy, Func<Task> act)
    {
        var saving = Redb.Configuration.PropsSaveStrategy;
        try
        {
            Redb.Configuration.PropsSaveStrategy = strategy;
            await act();
        }
        finally
        {
            Redb.Configuration.PropsSaveStrategy = saving;
        }
    }

    [Theory]
    [InlineData(PropsSaveStrategy.DeleteInsert)]
    [InlineData(PropsSaveStrategy.ChangeTracking)]
    public async Task AStoredObjectSavedWithoutItsProps_WritesItsHeaderOnly_AndKeepsItsValuesAndKeys(PropsSaveStrategy strategy)
    {
        var scheme = await Redb.SyncSchemeAsync<UntypedSaveProps>();
        var code = "untyped-" + Guid.NewGuid().ToString("N")[..8];
        var id = await Redb.SaveAsync(new RedbObject<UntypedSaveProps>
        {
            name = "first",
            Props = new UntypedSaveProps { Code = code, Labels = ["a", "b"] },
        });
        var rowsBefore = await Redb.Context.ExecuteScalarAsync<long?>(
            $"SELECT CAST(COUNT(*) AS BIGINT) FROM _values WHERE _id_object = {id}");

        await WithStrategy(strategy, () => Redb.SaveAsync(new RedbObject { Id = id, SchemeId = scheme.Id, Name = "renamed" }));

        (await Redb.Context.ExecuteScalarAsync<long?>($"SELECT CAST(COUNT(*) AS BIGINT) FROM _values WHERE _id_object = {id}"))
            .Should().Be(rowsBefore, "the values of the object stay");
        Redb.Cache.Clear();
        var loaded = (await Redb.LoadAsync<UntypedSaveProps>(id))!;
        loaded.name.Should().Be("renamed", "the header is written");
        loaded.Props.Code.Should().Be(code);
        loaded.Props.Labels.Should().Equal("a", "b");

        var taken = () => Redb.SaveAsync(new RedbObject<UntypedSaveProps> { Props = new UntypedSaveProps { Code = code } });
        await taken.Should().ThrowAsync<Exception>("the unique key of the object stays");

        // The next save with the class is not skipped by the hash shortcut.
        loaded.Props.Labels = ["c"];
        await WithStrategy(strategy, () => Redb.SaveAsync(loaded));
        Redb.Cache.Clear();
        (await Redb.LoadAsync<UntypedSaveProps>(id))!.Props.Labels.Should().Equal("c");
    }
}
