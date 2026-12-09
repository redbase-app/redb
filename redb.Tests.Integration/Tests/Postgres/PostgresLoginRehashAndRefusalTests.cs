using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.Postgres;

[Collection("Postgres")]
public class PostgresLoginRehashAndRefusalTests : LoginRehashAndRefusalTestsBase
{
    public PostgresLoginRehashAndRefusalTests(PostgresFixture fixture) : base(fixture.Redb) { }
}
