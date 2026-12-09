using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.Sqlite;

[Collection("Sqlite")]
public class SqliteTrashContainerScanTests : TrashContainerScanTestsBase
{
    public SqliteTrashContainerScanTests(SqliteFixture fixture) : base(fixture.ServiceProvider) { }
}
