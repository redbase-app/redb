using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.Postgres;

[Collection("Postgres")]
public class PostgresPropertyRenameTests : PropertyRenameTestsBase
{
    public PostgresPropertyRenameTests(PostgresFixture fixture) : base(fixture.Redb) { }
}
