using redb.Core;
using redb.Core.Query;
using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Helpers;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.MsSqlPro;

/// <summary>
/// WhereHasAncestor on SQL Server Pro: without maxDepth (and no root, parents, query depth or other tree filter) the
/// query walks down from the matching ancestors as its parents, in the statement that reads the page, as 4.7.8 did; with
/// maxDepth 1 it reads their children the same way; every other case lists the descendants first and sends their ids
/// back (the 4.8.0 form). Each case returns the right objects; the walk takes one data statement less than the listing.
/// </summary>
[Collection("MsSqlPro")]
public class MsSqlProHasAncestorFormTests
{
    private readonly IRedbService _redb;

    public MsSqlProHasAncestorFormTests(MsSqlProFixture fixture) => _redb = fixture.Redb;

    // root (marked) -> a -> b -> c, and root -> d. Only the root matches the ancestor condition.
    private async Task<(string Tag, long Root, long A, long B, long C, long D)> SeedAsync()
    {
        var tag = "ha-" + Guid.NewGuid().ToString("N")[..8];
        var root = TestDataFactory.CreateTreeNode($"{tag}-root", tag);
        root.Props.Description = "anchor";
        root.id = await _redb.SaveAsync(root);
        var a = TestDataFactory.CreateTreeNode($"{tag}-a", tag); a.Props.Description = "mid"; a.id = await _redb.CreateChildAsync(a, root);
        var b = TestDataFactory.CreateTreeNode($"{tag}-b", tag); b.id = await _redb.CreateChildAsync(b, a);
        var c = TestDataFactory.CreateTreeNode($"{tag}-c", tag); c.id = await _redb.CreateChildAsync(c, b);
        var d = TestDataFactory.CreateTreeNode($"{tag}-d", tag); d.id = await _redb.CreateChildAsync(d, root);
        return (tag, root.id, a.id, b.id, c.id, d.id);
    }

    private static async Task<(List<long> Ids, int Statements)> RunAsync(IRedbQueryable<TreeNodeProps> query)
    {
        List<long> ids = [];
        var statements = await CommandCounter.CountAsync(async () =>
            ids = (await query.ToListAsync()).Select(o => o.id).ToList());
        return (ids, statements);
    }

    [Fact]
    public async Task EachCase_ReturnsItsAnswer_InTheFormItsShapeCalls()
    {
        var (tag, root, a, b, c, d) = await SeedAsync();
        IRedbQueryable<TreeNodeProps> Tree() => _redb.TreeQuery<TreeNodeProps>().Where(n => n.Code == tag);

        // No maxDepth: every descendant of the root, walked from it.
        var any = await RunAsync(Tree().WhereHasAncestor<TreeNodeProps>(n => n.Code == tag && n.Description == "anchor"));
        any.Ids.Should().BeEquivalentTo([a, b, c, d]);

        // maxDepth 1: the children, walked from the root (the form of 2ba4c21e5).
        var children = await RunAsync(Tree().WhereHasAncestor<TreeNodeProps>(n => n.Code == tag && n.Description == "anchor", 1));
        children.Ids.Should().BeEquivalentTo([a, d]);

        // maxDepth 2: listed first, ids sent back.
        var two = await RunAsync(Tree().WhereHasAncestor<TreeNodeProps>(n => n.Code == tag && n.Description == "anchor", 2));
        two.Ids.Should().BeEquivalentTo([a, b, d]);

        // A root of the query: listed first. The ancestor is looked for inside the query's tree, so it is a, not the root.
        var rooted = await RunAsync(_redb.TreeQuery<TreeNodeProps>(root).Where(n => n.Code == tag)
            .WhereHasAncestor<TreeNodeProps>(n => n.Code == tag && n.Description == "mid"));
        rooted.Ids.Should().BeEquivalentTo([b, c]);

        // Another tree filter beside it (a second WhereHasAncestor): the first one is listed, the second resolved after it.
        var both = await RunAsync(Tree().WhereHasAncestor<TreeNodeProps>(n => n.Code == tag && n.Description == "anchor")
            .WhereHasAncestor<TreeNodeProps>(n => n.Code == tag && n.Description == "mid"));
        both.Ids.Should().BeEquivalentTo([b, c], "under the anchor and under a");

        // The walk reads the page in the statement that walks down; the listing adds the statement of the descendants.
        var counts = $"statements: no maxDepth {any.Statements}, maxDepth 1 {children.Statements}, maxDepth 2 {two.Statements}, " +
                     $"rooted {rooted.Statements}, two filters {both.Statements}";
        any.Statements.Should().BeLessThan(two.Statements, "no maxDepth walks down from the ancestors; {0}", counts);
        rooted.Statements.Should().Be(two.Statements, "a rooted query keeps the listing; {0}", counts);
        both.Statements.Should().BeGreaterThan(any.Statements, "another tree filter keeps the listing; {0}", counts);
    }
}
