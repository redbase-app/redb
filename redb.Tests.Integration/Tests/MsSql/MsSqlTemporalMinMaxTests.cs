using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.MsSql;

[Collection("MsSql")]
public class MsSqlTemporalMinMaxTests : TemporalMinMaxTestsBase
{
    public MsSqlTemporalMinMaxTests(MsSqlFixture fixture) : base(fixture.Redb) { }
}
