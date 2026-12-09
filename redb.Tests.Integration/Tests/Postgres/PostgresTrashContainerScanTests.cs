using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.Postgres;

[Collection("Postgres")]
public class PostgresTrashContainerScanTests : TrashContainerScanTestsBase
{
    public PostgresTrashContainerScanTests(PostgresFixture fixture) : base(fixture.ServiceProvider) { }
}
