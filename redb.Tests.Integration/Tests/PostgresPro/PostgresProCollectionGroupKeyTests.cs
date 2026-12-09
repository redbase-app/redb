using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.PostgresPro;

[Collection("PostgresPro")]
public class PostgresProCollectionGroupKeyTests : CollectionGroupKeyTestsBase
{
    public PostgresProCollectionGroupKeyTests(PostgresProFixture fixture) : base(fixture.ServiceProvider) { }
}
