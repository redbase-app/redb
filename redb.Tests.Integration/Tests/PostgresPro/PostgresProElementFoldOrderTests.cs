using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.PostgresPro;

[Collection("PostgresPro")]
public class PostgresProElementFoldOrderTests : ElementFoldOrderTestsBase
{
    public PostgresProElementFoldOrderTests(PostgresProFixture fixture) : base(fixture.ServiceProvider) { }
}
