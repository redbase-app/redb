using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.SqlitePro;

[Collection("SqlitePro")]
public class SqliteProCtHashShortcutRaceTests : CtHashShortcutRaceTestsBase
{
    public SqliteProCtHashShortcutRaceTests(SqliteProFixture fixture) : base(fixture.ServiceProvider) { }
}
