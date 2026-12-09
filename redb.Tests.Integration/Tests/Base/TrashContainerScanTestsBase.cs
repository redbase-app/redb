using Microsoft.Extensions.DependencyInjection;
using redb.Core;
using redb.Core.Exceptions;
using redb.Core.Models.Entities;
using redb.Core.Services;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// A trash container created under a parent (<c>SoftDeleteAsync(ids, trashParentId)</c>) is found like a top-level one: by
/// the background worker's scan (pending at once, running once stale) and by the owner's list of active deletions. Before
/// the fix both read only containers without a parent, so a parented container stayed 'pending' forever and the caller
/// of <see cref="IBackgroundDeletionService.DeleteAsync"/> was promised a purge that never came. The objects inside a
/// container carry the trash scheme and a parent too; they are never taken for containers.
/// </summary>
public abstract class TrashContainerScanTestsBase
{
    private readonly IServiceProvider _services;

    protected TrashContainerScanTestsBase(IServiceProvider services) => _services = services;

    private static string NewTag() => Guid.NewGuid().ToString("N")[..12];

    private static RedbObject<TrashTargetProps> Target(string tag, string role) =>
        new() { name = $"trash-scan-{role}-{tag}", Props = new TrashTargetProps { Title = role } };

    [Fact]
    public async Task ParentedContainer_IsScannedPendingAndStale_ListedForItsOwner_AndPurged()
    {
        await using var scope = _services.CreateAsyncScope();
        var redb = scope.ServiceProvider.GetRequiredService<IRedbService>();
        await redb.SyncSchemeAsync<TrashTargetProps>();
        var tag = NewTag();
        var owner = redb.SecurityContext.GetEffectiveUser().Id;

        var parentId = await redb.SaveAsync(Target(tag, "parent"));
        var targetId = await redb.SaveAsync(Target(tag, "target"));
        var mark = await redb.SoftDeleteAsync(new[] { targetId }, trashParentId: parentId);

        (await redb.GetOrphanedDeletionTasksAsync(30)).Should().ContainSingle(t => t.TrashId == mark.TrashId,
            "a pending container is the worker's work whether it has a parent or not")
            .Which.Total.Should().Be(1);
        (await redb.GetUserActiveDeletionsAsync(owner)).Should().ContainSingle(p => p.TrashId == mark.TrashId)
            .Which.Status.Should().Be(PurgeStatus.Pending);

        (await redb.TryClaimOrphanedTaskAsync(mark.TrashId, 30)).Should().BeTrue();
        (await redb.GetOrphanedDeletionTasksAsync(30)).Should().NotContain(t => t.TrashId == mark.TrashId,
            "a running container another worker touched within the timeout is not taken");
        await Task.Delay(200);
        (await redb.GetOrphanedDeletionTasksAsync(0)).Should().Contain(t => t.TrashId == mark.TrashId,
            "a running container untouched past the timeout is taken again, as a top-level one is");
        (await redb.GetUserActiveDeletionsAsync(owner)).Should().ContainSingle(p => p.TrashId == mark.TrashId)
            .Which.Status.Should().Be(PurgeStatus.Running);

        await redb.PurgeTrashAsync(mark.TrashId, mark.MarkedCount);
        (await redb.GetDeletionProgressAsync(mark.TrashId)).Should().BeNull("the purged container is gone");
        (await redb.Context.ExecuteScalarAsync<long>($"SELECT COUNT(*) FROM _objects WHERE _id = {targetId}")).Should().Be(0);
        (await redb.Context.ExecuteScalarAsync<long>($"SELECT COUNT(*) FROM _objects WHERE _id = {parentId}")).Should().Be(1,
            "the parent of the container is a live object and stays");
    }

    [Fact]
    public async Task TrashedObjects_WithAPendingValueOfTheirOwn_AreNeverTakenForContainers()
    {
        await using var scope = _services.CreateAsyncScope();
        var redb = scope.ServiceProvider.GetRequiredService<IRedbService>();
        await redb.SyncSchemeAsync<TrashTargetProps>();
        var tag = NewTag();
        var owner = redb.SecurityContext.GetEffectiveUser().Id;

        var parentId = await redb.SaveAsync(Target(tag, "parent"));
        var topId = await redb.SaveAsync(Target(tag, "top"));
        var nestedId = await redb.SaveAsync(Target(tag, "nested"));
        var top = await redb.SoftDeleteAsync(new[] { topId });
        var nested = await redb.SoftDeleteAsync(new[] { nestedId }, trashParentId: parentId);

        // The status column of a container is an object's own value column: a trashed object may hold the same words.
        await redb.Context.ExecuteAsync($"UPDATE _objects SET _value_string = 'pending' WHERE _id IN ({topId}, {nestedId})");

        var scanned = (await redb.GetOrphanedDeletionTasksAsync(30)).Select(t => t.TrashId).ToList();
        scanned.Should().Contain(new[] { top.TrashId, nested.TrashId });
        scanned.Should().NotContain(new[] { topId, nestedId }, "an object inside a container is not a container");
        var listed = (await redb.GetUserActiveDeletionsAsync(owner)).Select(p => p.TrashId).ToList();
        listed.Should().Contain(new[] { top.TrashId, nested.TrashId });
        listed.Should().NotContain(new[] { topId, nestedId });

        await redb.PurgeTrashAsync(top.TrashId, top.MarkedCount);
        await redb.PurgeTrashAsync(nested.TrashId, nested.MarkedCount);
    }

    [Fact]
    public async Task TrashParent_ThatIsItselfInTheTrash_IsRefused_BeforeAnythingMoves()
    {
        await using var scope = _services.CreateAsyncScope();
        var redb = scope.ServiceProvider.GetRequiredService<IRedbService>();
        await redb.SyncSchemeAsync<TrashTargetProps>();
        var tag = NewTag();

        var trashedId = await redb.SaveAsync(Target(tag, "trashed"));
        var liveId = await redb.SaveAsync(Target(tag, "live"));
        var earlier = await redb.SoftDeleteAsync(new[] { trashedId });

        // A trashed object and a trash container as the parent: either would make a container no scan ever finds.
        foreach (var parent in new[] { trashedId, earlier.TrashId })
        {
            var act = async () => await redb.SoftDeleteAsync(new[] { liveId }, trashParentId: parent);
            (await act.Should().ThrowAsync<ArgumentException>())
                .Which.Message.Should().Contain(parent.ToString()).And.Contain("cannot be placed inside the trash");
            (await redb.Context.ExecuteScalarAsync<long>($"SELECT COUNT(*) FROM _objects WHERE _id = {liveId} AND _id_scheme <> -10"))
                .Should().Be(1, "nothing moves when the parent is refused");
            (await redb.Context.ExecuteScalarAsync<long>($"SELECT COUNT(*) FROM _objects WHERE _id_parent = {parent} AND _id_scheme = -10 AND _id <> {trashedId}"))
                .Should().Be(0, "no container is created under the refused parent");
        }

        await redb.PurgeTrashAsync(earlier.TrashId, earlier.MarkedCount);
        await redb.DeleteAsync(liveId);
    }

    /// <summary>
    /// Deleted lines of an order go to a container under the order; later the order itself is soft-deleted. The lines'
    /// container lies in the deleted subtree (here under a line of the order, one level down) and moves to the root in
    /// the same mark: before, it stayed under the trashed order, no scan took it for a container, and the order's purge
    /// cascaded it away past the live-reference check or failed on the reference.
    /// </summary>
    [Fact]
    public async Task ContainerUnderAnObjectThatIsSoftDeletedLater_MovesToTheRoot_AndEachContainerPurgesOnItsOwn()
    {
        await using var scope = _services.CreateAsyncScope();
        var redb = scope.ServiceProvider.GetRequiredService<IRedbService>();
        await redb.SyncSchemeAsync<TrashTargetProps>();
        await redb.SyncSchemeAsync<TrashHolderProps>();
        var tag = NewTag();
        var owner = redb.SecurityContext.GetEffectiveUser().Id;

        var orderId = await redb.SaveAsync(Target(tag, "order-100"));
        var groupId = await redb.SaveAsync(new RedbObject<TrashTargetProps>
            { name = $"trash-scan-group-{tag}", parent_id = orderId, Props = new TrashTargetProps { Title = "group" } });
        var keptLineId = await redb.SaveAsync(new RedbObject<TrashTargetProps>
            { name = $"trash-scan-line-kept-{tag}", parent_id = groupId, Props = new TrashTargetProps { Title = "line" } });
        var referencedLineId = await redb.SaveAsync(new RedbObject<TrashTargetProps>
            { name = $"trash-scan-line-ref-{tag}", parent_id = groupId, Props = new TrashTargetProps { Title = "line" } });
        var freeLineId = await redb.SaveAsync(new RedbObject<TrashTargetProps>
            { name = $"trash-scan-line-free-{tag}", parent_id = groupId, Props = new TrashTargetProps { Title = "line" } });
        var holderId = await redb.SaveAsync(new RedbObject<TrashHolderProps>
        {
            name = $"trash-scan-holder-{tag}",
            Props = new TrashHolderProps { Title = tag, Target = new RedbObject<TrashTargetProps> { id = referencedLineId } }
        });

        // The lines' container sits under the group, one level below the order.
        var lines = await redb.SoftDeleteAsync(new[] { referencedLineId, freeLineId }, trashParentId: groupId);
        var order = await redb.SoftDeleteAsync(new[] { orderId });
        order.MarkedCount.Should().Be(3, "the order, its group and the line still on it");

        (await redb.Context.ExecuteScalarAsync<long>($"SELECT COUNT(*) FROM _objects WHERE _id = {lines.TrashId} AND _id_parent IS NULL"))
            .Should().Be(1, "a container in the deleted subtree moves to the root");
        (await redb.Context.ExecuteScalarAsync<long>($"SELECT COUNT(*) FROM _objects WHERE _id_parent = {lines.TrashId} AND _id_scheme = -10"))
            .Should().Be(2, "its objects stay in it");
        (await redb.GetOrphanedDeletionTasksAsync(30)).Select(t => t.TrashId).Should().Contain(new[] { lines.TrashId, order.TrashId });
        (await redb.GetUserActiveDeletionsAsync(owner)).Select(p => p.TrashId).Should().Contain(new[] { lines.TrashId, order.TrashId });

        await redb.PurgeTrashAsync(order.TrashId, order.MarkedCount);
        (await redb.GetDeletionProgressAsync(order.TrashId)).Should().BeNull("the order's container is purged");
        (await redb.Context.ExecuteScalarAsync<long>($"SELECT COUNT(*) FROM _objects WHERE _id IN ({orderId}, {groupId}, {keptLineId})"))
            .Should().Be(0);
        (await redb.Context.ExecuteScalarAsync<long>($"SELECT COUNT(*) FROM _objects WHERE _id IN ({referencedLineId}, {freeLineId})"))
            .Should().Be(2, "the lines' container is not cascaded away with the order");

        var act = async () => await redb.PurgeTrashAsync(lines.TrashId, lines.MarkedCount);
        var thrown = await act.Should().ThrowAsync<RedbObjectReferencedException>("the live reference to a line is honoured");
        thrown.Which.ReferencedObjectIds.Should().Contain(referencedLineId);
        thrown.Which.ReferencingObjectIds.Should().Contain(holderId);
        (await redb.Context.ExecuteScalarAsync<long>($"SELECT COUNT(*) FROM _objects WHERE _id = {freeLineId}")).Should().Be(0);

        await redb.DeleteAsync(holderId);
        await redb.PurgeTrashAsync(lines.TrashId, lines.MarkedCount);
        (await redb.GetDeletionProgressAsync(lines.TrashId)).Should().BeNull("the lines' container purges on its own");
    }
}
