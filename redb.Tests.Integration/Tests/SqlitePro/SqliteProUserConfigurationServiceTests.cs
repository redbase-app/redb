using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.SqlitePro;

[Collection("SqlitePro")]
public class SqliteProUserConfigurationServiceTests : UserConfigurationServiceTestsBase
{
    public SqliteProUserConfigurationServiceTests(SqliteProFixture fixture) : base(fixture.Redb, fixture.ServiceProvider) { }
}
