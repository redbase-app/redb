using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.MsSqlPro;

[Collection("MsSqlPro")]
public class MsSqlProElementFoldOrderTests : ElementFoldOrderTestsBase
{
    public MsSqlProElementFoldOrderTests(MsSqlProFixture fixture) : base(fixture.ServiceProvider) { }
}
