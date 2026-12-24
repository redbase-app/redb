using redb.Core.Models.Configuration;
using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.PostgresPro;

[Collection("PostgresPro")]
public class PostgresProListItemHeadHashTests : ListItemHeadHashTestsBase
{
    public PostgresProListItemHeadHashTests(PostgresProFixture fixture) : base(fixture.Redb) { }

    [Fact]
    public Task ChangedList_IsWritten_ChangeTracking() => ChangedListIsWrittenAsync(PropsSaveStrategy.ChangeTracking);
}
