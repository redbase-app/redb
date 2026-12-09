using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.MsSql;

[Collection("MsSql")]
public class MsSqlLargeValueReadTests : LargeValueReadTestsBase
{
    public MsSqlLargeValueReadTests(MsSqlFixture fixture) : base(fixture.Redb) { }
}
