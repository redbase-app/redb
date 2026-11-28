using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.MsSqlPro;

[Collection("MsSqlPro")]
public class MsSqlProRedundantArrayGuardTests : RedundantArrayGuardTestsBase
{
    public MsSqlProRedundantArrayGuardTests(MsSqlProFixture fixture) : base(fixture.Redb) { }
}
