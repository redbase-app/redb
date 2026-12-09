using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.MsSql;

[Collection("MsSql")]
public class MsSqlTrashContainerScanTests : TrashContainerScanTestsBase
{
    public MsSqlTrashContainerScanTests(MsSqlFixture fixture) : base(fixture.ServiceProvider) { }
}
