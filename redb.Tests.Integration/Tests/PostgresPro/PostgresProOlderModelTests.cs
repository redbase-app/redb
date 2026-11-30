using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.PostgresPro;

[Collection("PostgresPro")]
public class PostgresProOlderModelTests : OlderModelTestsBase
{
    public PostgresProOlderModelTests(PostgresProFixture fixture) : base(fixture.Redb) { }
}
