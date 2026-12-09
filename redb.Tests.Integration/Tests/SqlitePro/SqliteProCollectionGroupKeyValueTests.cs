using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.SqlitePro;

[Collection("SqlitePro")]
public class SqliteProCollectionGroupKeyValueTests : CollectionGroupKeyValueTestsBase
{
    public SqliteProCollectionGroupKeyValueTests(SqliteProFixture fixture) : base(fixture.ServiceProvider) { }
}
