using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.MsSqlPro;

[Collection("MsSqlPro")]
public class MsSqlProCtHashShortcutRaceTests : CtHashShortcutRaceTestsBase
{
    public MsSqlProCtHashShortcutRaceTests(MsSqlProFixture fixture) : base(fixture.ServiceProvider) { }
}
