using redb.Core;
using redb.Core.Models.Contracts;
using redb.Core.Models.Entities;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// A list of doubles or moments in a filter finds every object holding one of them, whatever the bits of the value.
/// </summary>
public abstract class DoubleListTestsBase
{
    private readonly IRedbService _redb;

    protected DoubleListTestsBase(IRedbService redb) => _redb = redb;

    [Fact]
    public async Task SixHundredRandomDoubles_EachIsFound()
    {
        const int count = 600;
        await _redb.SyncSchemeAsync<DoubleListRowProps>();
        var tag = "ldl-" + Guid.NewGuid().ToString("N")[..8];
        var random = new Random(20261218);
        var values = new HashSet<double>();
        // The smallest subnormal, the smallest normal, the largest, and values that need all 17 digits.
        foreach (var v in new[] { double.Epsilon, -double.Epsilon, 2.2250738585072014E-308, double.MaxValue, 1.080199644418542E+17, -30629664980365870.0 })
            values.Add(v);
        while (values.Count < count)
        {
            var v = BitConverter.Int64BitsToDouble(random.NextInt64(long.MinValue, long.MaxValue));
            if (double.IsFinite(v) && v != 0)
                values.Add(v);
        }
        var list = values.ToList();
        var ids = await _redb.SaveAsync(list.Select((v, i) => (IRedbObject)new RedbObject<DoubleListRowProps>
        {
            name = $"{tag}-{i}", Props = new DoubleListRowProps { Tag = tag, Value = v },
        }).ToList());

        var found = (await _redb.Query<DoubleListRowProps>().Where(p => p.Tag == tag && list.Contains(p.Value)).ToListAsync())
            .Select(o => o.Id).ToHashSet();

        var missing = ids.Select((id, i) => (id, i)).Where(x => !found.Contains(x.id)).Select(x => list[x.i].ToString("R")).ToList();
        missing.Should().BeEmpty("every listed double is held by one object");
        found.Should().HaveCount(count);
    }

    /// <summary>The same for moments with ticks: SQLite stores a date as its Julian day, a double.</summary>
    [Fact]
    public async Task SixHundredRandomMoments_EachIsFound()
    {
        const int count = 600;
        await _redb.SyncSchemeAsync<DoubleListRowProps>();
        var tag = "ldm-" + Guid.NewGuid().ToString("N")[..8];
        var random = new Random(20261219);
        var from = new DateTimeOffset(1900, 1, 1, 0, 0, 0, TimeSpan.Zero).UtcTicks;
        var to = new DateTimeOffset(2200, 1, 1, 0, 0, 0, TimeSpan.Zero).UtcTicks;
        var moments = new HashSet<DateTimeOffset>();
        while (moments.Count < count)
            moments.Add(new DateTimeOffset(random.NextInt64(from, to), TimeSpan.Zero));
        var list = moments.ToList();
        var ids = await _redb.SaveAsync(list.Select((at, i) => (IRedbObject)new RedbObject<DoubleListRowProps>
        {
            name = $"{tag}-{i}", Props = new DoubleListRowProps { Tag = tag, At = at },
        }).ToList());

        var found = (await _redb.Query<DoubleListRowProps>().Where(p => p.Tag == tag && list.Contains(p.At)).ToListAsync())
            .Select(o => o.Id).ToHashSet();

        // By the objects, not by the moments read back: SQLite keeps a Julian day.
        var missing = ids.Select((id, i) => (id, i)).Where(x => !found.Contains(x.id)).Select(x => list[x.i].ToString("O")).ToList();
        missing.Should().BeEmpty("every listed moment is held by one object");
        found.Should().HaveCount(count);
    }
}
