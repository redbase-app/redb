using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.SqlitePro;

[Collection("SqlitePro")]
public class SqliteProDoubleListTests : DoubleListTestsBase
{
    public SqliteProDoubleListTests(SqliteProFixture fixture) : base(fixture.Redb) { }
}
