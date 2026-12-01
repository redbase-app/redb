using redb.Core;
using redb.Core.Query;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>Free has no query planner: <c>redb.WithQueryPlanner(bool)</c> opens a block that changes nothing.</summary>
public abstract class FreeQueryPlannerBlockTestsBase
{
    protected readonly IRedbService Redb;

    protected FreeQueryPlannerBlockTestsBase(IRedbService redb) => Redb = redb;

    [Fact]
    public void Block_OnFree_ChangesNothing()
    {
        using (Redb.WithQueryPlanner(false))
        {
            QueryPlannerScope.BlockValue.Should().BeNull("Free has no planner to switch");
            using (Redb.WithQueryPlanner(true))
                QueryPlannerScope.BlockValue.Should().BeNull();
        }
    }
}
