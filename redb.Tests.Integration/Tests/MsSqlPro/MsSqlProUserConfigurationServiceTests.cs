using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.MsSqlPro;

[Collection("MsSqlPro")]
public class MsSqlProUserConfigurationServiceTests : UserConfigurationServiceTestsBase
{
    public MsSqlProUserConfigurationServiceTests(MsSqlProFixture fixture) : base(fixture.Redb, fixture.ServiceProvider) { }
}
