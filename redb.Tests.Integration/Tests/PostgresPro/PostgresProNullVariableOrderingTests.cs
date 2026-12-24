using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.PostgresPro;

[Collection("PostgresPro")]
public class PostgresProNullVariableOrderingTests : NullVariableOrderingTestsBase
{
    public PostgresProNullVariableOrderingTests(PostgresProFixture fixture) : base(fixture.Redb) { }
}
