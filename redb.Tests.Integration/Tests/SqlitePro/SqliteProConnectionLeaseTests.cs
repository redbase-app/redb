using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.SqlitePro;

[Collection("SqlitePro")]
public class SqliteProConnectionLeaseTests : ConnectionLeaseTestsBase
{
    public SqliteProConnectionLeaseTests(SqliteProFixture fixture) : base(fixture.ServiceProvider) { }

    protected override string CreateProbeTableSql =>
        "CREATE TABLE IF NOT EXISTS connection_lease_rows (tag TEXT NOT NULL)";

    protected override bool AmbientLeaseCarriesTransaction => true;
}
