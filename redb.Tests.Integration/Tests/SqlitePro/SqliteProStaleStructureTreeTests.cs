using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.SqlitePro;

[Collection("SqlitePro")]
public class SqliteProStaleStructureTreeTests : StaleStructureTreeTestsBase
{
    public SqliteProStaleStructureTreeTests(SqliteProFixture fixture) : base(fixture.Redb) { }

    protected override string GuidLiteral(Guid value) => $"x'{value:N}'";
}
