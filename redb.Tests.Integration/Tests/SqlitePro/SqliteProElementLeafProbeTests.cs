using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.SqlitePro;

/// <summary>
/// With the planner on, a page whose narrow condition is a Contains over an array of simple values reads the element rows
/// of the value through the capped probe, as on PostgreSQL: fewer than the cap seed the streams, the cap reached keeps the
/// form the query has without the probe. The answers are held equal to the other form by PvtPrefilterEquivalenceTestsBase.
/// </summary>
[Collection("SqlitePro")]
public class SqliteProElementLeafProbeTests
{
    private readonly redb.Core.IRedbService _redb;

    public SqliteProElementLeafProbeTests(SqliteProFixture fixture) => _redb = fixture.Redb;

    [Fact]
    public async Task Contains_IsProbedOnItsElementRows_UpToTheCap()
    {
        var restore = _redb.Configuration.EnablePvtPrefilter;
        try
        {
            _redb.UpdateConfiguration(c => c.EnablePvtPrefilter = true);
            var sql = await _redb.Query<EmployeeProps>().Where(e => e.Skills!.Contains("Azure")).Take(10).ToSqlStringAsync();

            sql.Should().Contain("pvt_probe AS MATERIALIZED", "the element rows are probed:\n{0}", sql)
                .And.Contain("v._array_index IS NOT NULL LIMIT 5000", "up to the cap, on the element rows:\n{0}", sql);
        }
        finally
        {
            _redb.UpdateConfiguration(c => c.EnablePvtPrefilter = restore);
        }
    }
}
