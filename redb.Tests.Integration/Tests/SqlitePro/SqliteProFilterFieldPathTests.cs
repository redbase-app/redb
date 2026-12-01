using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.SqlitePro;

[Collection("SqlitePro")]
public class SqliteProFilterFieldPathTests : FilterFieldPathTestsBase
{
    public SqliteProFilterFieldPathTests(SqliteProFixture fixture) : base(fixture.Redb) { }

    protected override bool ReadsElementsByIndex => true;
}
