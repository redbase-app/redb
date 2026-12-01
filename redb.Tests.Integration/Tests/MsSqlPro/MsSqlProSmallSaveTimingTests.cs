using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;
using Xunit.Abstractions;

namespace redb.Tests.Integration.Tests.MsSqlPro;

[Collection("MsSqlPro")]
public class MsSqlProSmallSaveTimingTests : SmallSaveTimingTestsBase
{
    public MsSqlProSmallSaveTimingTests(MsSqlProFixture fixture, ITestOutputHelper output) : base(fixture.ServiceProvider, output) { }

    protected override string? PlanCacheReportSql => MsSql.MsSqlPlanCache.InsertReport;
}