using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.SqlitePro;

[Collection("SqlitePro")]
public class SqliteProKeyDrawTests : KeyDrawTestsBase
{
    public SqliteProKeyDrawTests(SqliteProFixture fixture) : base(fixture.Redb) { }
}
