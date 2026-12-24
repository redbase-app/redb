using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.Sqlite;

[Collection("Sqlite")]
public class SqliteListItemHeadHashTests : ListItemHeadHashTestsBase
{
    public SqliteListItemHeadHashTests(SqliteFixture fixture) : base(fixture.Redb) { }
}
