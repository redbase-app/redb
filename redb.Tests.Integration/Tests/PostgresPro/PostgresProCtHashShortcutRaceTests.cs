using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.PostgresPro;

[Collection("PostgresPro")]
public class PostgresProCtHashShortcutRaceTests : CtHashShortcutRaceTestsBase
{
    public PostgresProCtHashShortcutRaceTests(PostgresProFixture fixture) : base(fixture.ServiceProvider) { }
}
