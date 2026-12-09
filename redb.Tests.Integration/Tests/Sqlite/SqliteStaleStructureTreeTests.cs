using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.Sqlite;

[Collection("Sqlite")]
public class SqliteStaleStructureTreeTests : StaleStructureTreeTestsBase
{
    public SqliteStaleStructureTreeTests(SqliteFixture fixture) : base(fixture.Redb) { }

    protected override bool HasChangeTracking => false;

    protected override bool ReadsAcrossTypeChange => false;

    protected override string GuidLiteral(Guid value) => $"x'{value:N}'";
}
