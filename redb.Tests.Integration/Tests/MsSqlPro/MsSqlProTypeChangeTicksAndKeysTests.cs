using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.MsSqlPro;

[Collection("MsSqlPro")]
public class MsSqlProTypeChangeTicksAndKeysTests : TypeChangeTicksAndKeysTestsBase
{
    public MsSqlProTypeChangeTicksAndKeysTests(MsSqlProFixture fixture) : base(fixture.Redb, fixture.ServiceProvider) { }

    protected override string TextType => "NVARCHAR(100)";
}
