using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.SqlitePro;

[Collection("SqlitePro")]
public class SqliteProTrashContainerScanTests : TrashContainerScanTestsBase
{
    public SqliteProTrashContainerScanTests(SqliteProFixture fixture) : base(fixture.ServiceProvider) { }
}
