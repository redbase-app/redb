using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.PostgresPro;

[Collection("PostgresPro")]
public class PostgresProEnumComparisonTests : EnumComparisonTestsBase
{
    public PostgresProEnumComparisonTests(PostgresProFixture fixture) : base(fixture.Redb) { }
}
