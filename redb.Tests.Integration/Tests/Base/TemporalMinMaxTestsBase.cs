using redb.Core;
using redb.Core.Models.Entities;
using redb.Core.Query;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// MinAsync and MaxAsync over a date field return the stored extreme. The single-aggregate path reads a decimal, and a
/// date column (timestamptz on PostgreSQL, datetimeoffset on SQL Server) read into a decimal came back as null.
/// TimeSpan and TimeOnly are ticks in a number column and are checked alongside.
///
/// Each test reads only the objects it seeded (by id), so the shared database stays out.
/// </summary>
public abstract class TemporalMinMaxTestsBase
{
    protected readonly IRedbService Redb;

    protected TemporalMinMaxTestsBase(IRedbService redb) => Redb = redb;

    private async Task SeedAsync(List<long> ids)
    {
        await Redb.SyncSchemeAsync<MigrationLiteralProbeProps>();
        foreach (var k in new[] { 1, 2, 3 })
        {
            var obj = new RedbObject<MigrationLiteralProbeProps>
            {
                name = "temporal-minmax-" + k,
                Props = new MigrationLiteralProbeProps
                {
                    At = new DateTime(2020, k, 1, 10, 30, 0, DateTimeKind.Utc),
                    Seen = new DateTimeOffset(2021, k, 1, 8, 0, 0, TimeSpan.Zero),
                    Day = new DateOnly(2022, k, 15),
                    Clock = new TimeOnly(k, 15),
                    Span = TimeSpan.FromMinutes(90 * k)
                }
            };
            ids.Add(await Redb.SaveAsync(obj));
        }
    }

    private IRedbQueryable<MigrationLiteralProbeProps> Seeded(List<long> ids) =>
        Redb.Query<MigrationLiteralProbeProps>().WhereRedb(o => ids.Contains(o.Id));

    /// <summary>Seeds, runs the checks and deletes the seeded objects whatever the outcome: the PG and SQL Server
    /// databases are shared between runs.</summary>
    private async Task WithSeededAsync(Func<List<long>, Task> check)
    {
        var ids = new List<long>();
        try
        {
            await SeedAsync(ids);
            await check(ids);
        }
        finally
        {
            if (ids.Count > 0) await Redb.DeleteAsync(ids);
        }
    }

    [Fact]
    public Task MinMax_DateTime_ReturnsTheStoredExtremes() => WithSeededAsync(async ids =>
    {
        (await Seeded(ids).MinAsync(p => p.At!.Value)).Should().Be(new DateTime(2020, 1, 1, 10, 30, 0, DateTimeKind.Utc));
        (await Seeded(ids).MaxAsync(p => p.At!.Value)).Should().Be(new DateTime(2020, 3, 1, 10, 30, 0, DateTimeKind.Utc));
    });

    [Fact]
    public Task MinMax_DateTimeOffset_ReturnsTheStoredExtremes() => WithSeededAsync(async ids =>
    {
        (await Seeded(ids).MinAsync(p => p.Seen!.Value)).Should().Be(new DateTimeOffset(2021, 1, 1, 8, 0, 0, TimeSpan.Zero));
        (await Seeded(ids).MaxAsync(p => p.Seen!.Value)).Should().Be(new DateTimeOffset(2021, 3, 1, 8, 0, 0, TimeSpan.Zero));
    });

    [Fact]
    public Task MinMax_DateOnly_ReturnsTheStoredExtremes() => WithSeededAsync(async ids =>
    {
        (await Seeded(ids).MinAsync(p => p.Day!.Value)).Should().Be(new DateOnly(2022, 1, 15));
        (await Seeded(ids).MaxAsync(p => p.Day!.Value)).Should().Be(new DateOnly(2022, 3, 15));
    });

    [Fact]
    public Task MinMax_TimeOnlyAndTimeSpan_ReturnTheStoredExtremes() => WithSeededAsync(async ids =>
    {
        (await Seeded(ids).MinAsync(p => p.Clock!.Value)).Should().Be(new TimeOnly(1, 15));
        (await Seeded(ids).MaxAsync(p => p.Clock!.Value)).Should().Be(new TimeOnly(3, 15));
        (await Seeded(ids).MinAsync(p => p.Span!.Value)).Should().Be(TimeSpan.FromMinutes(90));
        (await Seeded(ids).MaxAsync(p => p.Span!.Value)).Should().Be(TimeSpan.FromMinutes(270));
    });
}
