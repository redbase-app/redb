using redb.Core;
using redb.Core.Models.Entities;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// AddNewObjectsAsync outside a caller transaction writes the object rows and then the value rows. When the value insert
/// fails, the create as a whole has failed: none of its objects may stay behind without their values. The failure here is
/// a duplicate key of a [RedbUnique] field, which the value rows carry; it does not depend on the scheme.
/// </summary>
public abstract class BulkCreateAtomicityTestsBase : IAsyncLifetime
{
    private const string Marker = "bulk-create-atomicity";

    protected readonly IRedbService Redb;

    protected BulkCreateAtomicityTestsBase(IRedbService redb) => Redb = redb;

    public async Task InitializeAsync()
    {
        await Redb.SyncSchemeAsync<UniqueOrderProps>();
        await CleanAsync();
    }

    public Task DisposeAsync() => CleanAsync();

    private Task CleanAsync() =>
        Redb.Context.ExecuteAsync($"DELETE FROM _objects WHERE _name LIKE '{Marker}%'");

    private Task<long> CountAsync(string name) =>
        Redb.Context.ExecuteScalarAsync<long>($"SELECT COUNT(*) FROM _objects WHERE _name = '{name}'");

    [Fact]
    public async Task AddNewObjects_WhenTheValueInsertFails_LeavesNoObjectBehind()
    {
        var code = $"{Marker}-{Guid.NewGuid():N}";
        await Redb.SaveAsync(new RedbObject<UniqueOrderProps>
            { name = $"{Marker}-seed", Props = new UniqueOrderProps { Code = code } });

        var duplicate = new RedbObject<UniqueOrderProps>
            { name = $"{Marker}-duplicate", Props = new UniqueOrderProps { Code = code, Note = "the key is taken" } };
        var create = () => Redb.AddNewObjectsAsync(new[] { duplicate });

        await create.Should().ThrowAsync<Exception>("the value rows break the unique key of Code");
        Redb.Context.IsInTransaction.Should().BeFalse("the create ran on its own, outside a caller transaction");
        (await CountAsync($"{Marker}-duplicate")).Should().Be(0, "a failed create leaves no object row without its values");
        (await CountAsync($"{Marker}-seed")).Should().Be(1);
    }
}
