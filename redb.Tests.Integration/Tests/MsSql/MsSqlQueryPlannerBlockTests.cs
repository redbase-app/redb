using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.MsSql;

[Collection("MsSql")]
public class MsSqlQueryPlannerBlockTests : FreeQueryPlannerBlockTestsBase
{
    public MsSqlQueryPlannerBlockTests(MsSqlFixture fixture) : base(fixture.Redb) { }
}
