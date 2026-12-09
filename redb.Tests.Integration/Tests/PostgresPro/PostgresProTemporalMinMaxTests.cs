using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.PostgresPro;

[Collection("PostgresPro")]
public class PostgresProTemporalMinMaxTests : TemporalMinMaxTestsBase
{
    public PostgresProTemporalMinMaxTests(PostgresProFixture fixture) : base(fixture.Redb) { }
}
