using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.PostgresPro;

[Collection("PostgresPro")]
public class PostgresProCollectionGroupKeyValueTests : CollectionGroupKeyValueTestsBase
{
    public PostgresProCollectionGroupKeyValueTests(PostgresProFixture fixture) : base(fixture.ServiceProvider) { }
}
