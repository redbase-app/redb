using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.Sqlite;

[Collection("Sqlite")]
public class SqliteCollectionKindChangeTests : CollectionKindChangeTestsBase
{
    public SqliteCollectionKindChangeTests(SqliteFixture fixture) : base(fixture.Redb) { }
}
