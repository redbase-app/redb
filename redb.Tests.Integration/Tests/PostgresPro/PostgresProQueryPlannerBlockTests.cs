using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.PostgresPro;

[Collection("PostgresPro")]
public class PostgresProQueryPlannerBlockTests : QueryPlannerBlockTestsBase
{
    public PostgresProQueryPlannerBlockTests(PostgresProFixture fixture) : base(fixture.Redb, fixture.ServiceProvider) { }
}
