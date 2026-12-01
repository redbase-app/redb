using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.MsSql;

[Collection("MsSql")]
public class MsSqlUserConfigurationServiceTests : UserConfigurationServiceTestsBase
{
    public MsSqlUserConfigurationServiceTests(MsSqlFixture fixture) : base(fixture.Redb, fixture.ServiceProvider) { }
}
