using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.PostgresPro;

[Collection("PostgresPro")]
public class PostgresProHashCanonCollisionTests : HashCanonCollisionTestsBase
{
    public PostgresProHashCanonCollisionTests(PostgresProFixture fixture) : base(fixture.Redb) { }
}
