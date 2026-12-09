using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.PostgresPro;

[Collection("PostgresPro")]
public class PostgresProTypeChangeTicksAndKeysTests : TypeChangeTicksAndKeysTestsBase
{
    public PostgresProTypeChangeTicksAndKeysTests(PostgresProFixture fixture) : base(fixture.Redb, fixture.ServiceProvider) { }

    protected override string TextType => "TEXT";
}
