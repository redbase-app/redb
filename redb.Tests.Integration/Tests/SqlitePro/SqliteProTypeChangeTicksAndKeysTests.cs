using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.SqlitePro;

[Collection("SqlitePro")]
public class SqliteProTypeChangeTicksAndKeysTests : TypeChangeTicksAndKeysTestsBase
{
    public SqliteProTypeChangeTicksAndKeysTests(SqliteProFixture fixture) : base(fixture.Redb, fixture.ServiceProvider) { }

    protected override string TextType => "TEXT";
}
