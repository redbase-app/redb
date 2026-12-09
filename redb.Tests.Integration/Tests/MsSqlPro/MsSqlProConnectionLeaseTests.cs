using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.MsSqlPro;

[Collection("MsSqlPro")]
public class MsSqlProConnectionLeaseTests : ConnectionLeaseTestsBase
{
    public MsSqlProConnectionLeaseTests(MsSqlProFixture fixture) : base(fixture.ServiceProvider) { }

    protected override string CreateProbeTableSql =>
        "IF OBJECT_ID(N'dbo.connection_lease_rows', N'U') IS NULL CREATE TABLE dbo.connection_lease_rows (tag nvarchar(100) NOT NULL);";

    protected override bool AmbientLeaseCarriesTransaction => false;
}
