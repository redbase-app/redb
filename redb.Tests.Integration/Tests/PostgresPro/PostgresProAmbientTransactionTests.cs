using redb.Core.Data;
using redb.Postgres.Data;
using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.PostgresPro;

[Collection("PostgresPro")]
public class PostgresProAmbientTransactionTests : AmbientTransactionTestsBase
{
    public PostgresProAmbientTransactionTests(PostgresProFixture fixture) : base(fixture.ServiceProvider) { }

    protected override string CreateProbeTableSql =>
        "CREATE TABLE IF NOT EXISTS ambient_tx_rows (tag varchar(100) NOT NULL)";

    protected override string SlowStatementSql => "SELECT 1 FROM pg_sleep(2)";

    protected override IRedbConnection CreateStandaloneConnection(IServiceProvider services, bool differentSessionSettings)
        => new NpgsqlRedbConnection(NpgsqlDataSourceFactory.Create(
            ConnString("Postgres"), stringCollation: null, lazyReferences: differentSessionSettings));
}
