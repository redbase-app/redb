using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.PostgresPro;

[Collection("PostgresPro")]
public class PostgresProKeyDrawTests : KeyDrawTestsBase
{
    public PostgresProKeyDrawTests(PostgresProFixture fixture) : base(fixture.Redb) { }
}
