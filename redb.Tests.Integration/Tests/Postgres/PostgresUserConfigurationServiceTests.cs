using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.Postgres;

[Collection("Postgres")]
public class PostgresUserConfigurationServiceTests : UserConfigurationServiceTestsBase
{
    public PostgresUserConfigurationServiceTests(PostgresFixture fixture) : base(fixture.Redb, fixture.ServiceProvider) { }
}
