using redb.Core.Models.Configuration;
using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.SqlitePro;

[Collection("SqlitePro")]
public class SqliteProListItemHeadHashTests : ListItemHeadHashTestsBase
{
    public SqliteProListItemHeadHashTests(SqliteProFixture fixture) : base(fixture.Redb) { }

    [Fact]
    public Task ChangedList_IsWritten_ChangeTracking() => ChangedListIsWrittenAsync(PropsSaveStrategy.ChangeTracking);
}
