using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.MsSqlPro;

[Collection("MsSqlPro")]
public class MsSqlProElementIndexFilterTests : ElementIndexFilterTestsBase
{
    public MsSqlProElementIndexFilterTests(MsSqlProFixture fixture) : base(fixture.Redb) { }
}
