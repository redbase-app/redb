using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.PostgresPro;

[Collection("PostgresPro")]
public class PostgresProSchemeRenameTests : SchemeRenameTestsBase
{
    public PostgresProSchemeRenameTests(PostgresProFixture fixture) : base(fixture.Redb) { }
}
