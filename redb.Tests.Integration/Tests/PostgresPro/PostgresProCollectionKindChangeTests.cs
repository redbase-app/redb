using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.PostgresPro;

[Collection("PostgresPro")]
public class PostgresProCollectionKindChangeTests : CollectionKindChangeTestsBase
{
    public PostgresProCollectionKindChangeTests(PostgresProFixture fixture) : base(fixture.Redb) { }
}
