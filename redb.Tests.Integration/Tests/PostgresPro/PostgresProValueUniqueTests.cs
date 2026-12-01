using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.PostgresPro;

[Collection("PostgresPro")]
public class PostgresProValueUniqueTests : ValueUniqueTestsBase
{
    public PostgresProValueUniqueTests(PostgresProFixture fixture) : base(fixture.Redb, fixture.ServiceProvider) { }
}
