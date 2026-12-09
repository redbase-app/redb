using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.Postgres;

[Collection("Postgres")]
public class PostgresTemporalMinMaxTests : TemporalMinMaxTestsBase
{
    public PostgresTemporalMinMaxTests(PostgresFixture fixture) : base(fixture.Redb) { }
}
