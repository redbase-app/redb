using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.PostgresPro;

[Collection("PostgresPro")]
public class PostgresProConnectionLeaseTests : ConnectionLeaseTestsBase
{
    public PostgresProConnectionLeaseTests(PostgresProFixture fixture) : base(fixture.ServiceProvider) { }

    protected override string CreateProbeTableSql =>
        "CREATE TABLE IF NOT EXISTS connection_lease_rows (tag varchar(100) NOT NULL)";

    protected override bool AmbientLeaseCarriesTransaction => false;
}
