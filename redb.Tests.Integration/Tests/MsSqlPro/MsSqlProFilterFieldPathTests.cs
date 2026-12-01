using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.MsSqlPro;

[Collection("MsSqlPro")]
public class MsSqlProFilterFieldPathTests : FilterFieldPathTestsBase
{
    public MsSqlProFilterFieldPathTests(MsSqlProFixture fixture) : base(fixture.Redb) { }

    protected override bool ReadsElementsByIndex => true;
}
