using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.PostgresPro;

[Collection("PostgresPro")]
public class PostgresProEntryListFilterTests : EntryListFilterTestsBase
{
    public PostgresProEntryListFilterTests(PostgresProFixture fixture) : base(fixture.Redb) { }
}
