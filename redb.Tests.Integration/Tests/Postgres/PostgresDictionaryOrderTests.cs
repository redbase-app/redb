using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.Postgres;

[Collection("Postgres")]
public class PostgresDictionaryOrderTests : DictionaryOrderTestsBase
{
    public PostgresDictionaryOrderTests(PostgresFixture fixture) : base(fixture.Redb) { }
}
