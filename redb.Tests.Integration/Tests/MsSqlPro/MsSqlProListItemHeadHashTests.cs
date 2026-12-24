using redb.Core.Models.Configuration;
using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.MsSqlPro;

[Collection("MsSqlPro")]
public class MsSqlProListItemHeadHashTests : ListItemHeadHashTestsBase
{
    public MsSqlProListItemHeadHashTests(MsSqlProFixture fixture) : base(fixture.Redb) { }

    [Fact]
    public Task ChangedList_IsWritten_ChangeTracking() => ChangedListIsWrittenAsync(PropsSaveStrategy.ChangeTracking);
}
