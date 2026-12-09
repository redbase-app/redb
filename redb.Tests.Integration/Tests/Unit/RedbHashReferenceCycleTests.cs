using redb.Core.Models.Entities;
using redb.Core.Utils;

namespace redb.Tests.Integration.Tests.Unit;

/// <summary>
/// The object hash walks nested classes of the Props by reflection. A graph where a nested object is reached again
/// through its own properties (a back-reference) has no end: the walk must stop with an error that names the cycle,
/// not recurse until the stack overflows and takes the process down. One object reached twice without a cycle (a
/// shared instance) is not a cycle and hashes as before.
/// </summary>
public sealed class RedbHashReferenceCycleTests
{
    public sealed class CycleNode
    {
        public string? Name { get; set; }
        public CycleNode? Next { get; set; }
    }

    public sealed class CycleHolder
    {
        public CycleNode? Head { get; set; }
        public List<CycleNode>? Items { get; set; }
    }

    [Fact]
    public void BackReferenceThroughAClassProperty_IsRefused()
    {
        var a = new CycleNode { Name = "a" };
        var b = new CycleNode { Name = "b", Next = a };
        a.Next = b;

        var act = () => RedbHash.ComputeFor(new RedbObject<CycleHolder> { id = 1, Props = new CycleHolder { Head = a } });

        act.Should().Throw<InvalidOperationException>()
            .WithMessage($"*reference cycle*{nameof(CycleNode)}*");
    }

    [Fact]
    public void BackReferenceThroughAListElement_IsRefused()
    {
        var a = new CycleNode { Name = "a" };
        a.Next = a;

        var act = () => RedbHash.ComputeFor(new RedbObject<CycleHolder> { id = 1, Props = new CycleHolder { Items = [a] } });

        act.Should().Throw<InvalidOperationException>().WithMessage("*reference cycle*");
    }

    [Fact]
    public void SharedInstanceWithoutACycle_HashesLikeTwoEqualCopies()
    {
        var shared = new CycleNode { Name = "s" };
        var sharedHash = RedbHash.ComputeFor(new RedbObject<CycleHolder>
            { id = 1, Props = new CycleHolder { Head = shared, Items = [shared, shared] } });
        var copiesHash = RedbHash.ComputeFor(new RedbObject<CycleHolder>
            { id = 1, Props = new CycleHolder { Head = new() { Name = "s" }, Items = [new() { Name = "s" }, new() { Name = "s" }] } });

        sharedHash.Should().NotBeNull();
        sharedHash.Should().Be(copiesHash);
    }
}
