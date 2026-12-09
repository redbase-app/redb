using System.Linq.Expressions;
using redb.Core;
using redb.Core.Models.Entities;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// A filter on an enum field, nullable or not, with a constant or a captured value, by == and !=, against null, and in a
/// Contains: each returns the ids the same filter returns on the text twin that holds the stored name.
/// </summary>
public abstract class EnumComparisonTestsBase
{
    protected readonly IRedbService Redb;

    protected EnumComparisonTestsBase(IRedbService redb) => Redb = redb;

    [Fact]
    public async Task EnumFilters_ReturnTheIdsOfTheSameFilterOnTheStoredName()
    {
        await Redb.SyncSchemeAsync<EnumComparisonProps>();
        var tag = $"enum-cmp-{Guid.NewGuid():N}";
        var shades = new ComparisonShade?[] { ComparisonShade.Red, ComparisonShade.Green, ComparisonShade.Blue, null };
        var objects = Enumerable.Range(0, 8).Select(i =>
        {
            var maybe = shades[i % 4];
            var always = (ComparisonShade)(i % 3);
            return new RedbObject<EnumComparisonProps>
            {
                name = $"{tag}-{i}",
                Props = new EnumComparisonProps
                {
                    Tag = tag, Maybe = maybe, MaybeName = maybe?.ToString(), Always = always, AlwaysName = always.ToString(),
                }
            };
        }).ToList();
        await Redb.SaveAsync(objects);

        ComparisonShade? maybeGreen = ComparisonShade.Green;
        var green = ComparisonShade.Green;
        ComparisonShade? noShade = null;
        var nullable = new List<ComparisonShade?> { ComparisonShade.Red, ComparisonShade.Blue };
        var plain = new List<ComparisonShade> { ComparisonShade.Red, ComparisonShade.Blue };
        var names = new List<string?> { "Red", "Blue" };

        var cases = new (string Name, Expression<Func<EnumComparisonProps, bool>> Enum, Expression<Func<EnumComparisonProps, bool>> Text)[]
        {
            ("nullable == constant", p => p.Maybe == ComparisonShade.Green, p => p.MaybeName == "Green"),
            ("nullable != constant", p => p.Maybe != ComparisonShade.Green, p => p.MaybeName != "Green"),
            ("constant == nullable", p => ComparisonShade.Green == p.Maybe, p => p.MaybeName == "Green"),
            ("nullable == captured nullable", p => p.Maybe == maybeGreen, p => p.MaybeName == "Green"),
            ("nullable != captured nullable", p => p.Maybe != maybeGreen, p => p.MaybeName != "Green"),
            ("nullable == captured plain", p => p.Maybe == green, p => p.MaybeName == "Green"),
            ("nullable == null", p => p.Maybe == null, p => p.MaybeName == null),
            ("nullable != null", p => p.Maybe != null, p => p.MaybeName != null),
            ("nullable == captured null", p => p.Maybe == noShade, p => p.MaybeName == null),
            ("nullable in Contains", p => nullable.Contains(p.Maybe), p => names.Contains(p.MaybeName)),
            ("plain == constant", p => p.Always == ComparisonShade.Green, p => p.AlwaysName == "Green"),
            ("plain != constant", p => p.Always != ComparisonShade.Green, p => p.AlwaysName != "Green"),
            ("plain == captured", p => p.Always == green, p => p.AlwaysName == "Green"),
            ("plain != captured", p => p.Always != green, p => p.AlwaysName != "Green"),
            ("plain in Contains", p => plain.Contains(p.Always), p => names.Contains(p.AlwaysName)),
        };

        var failures = new List<string>();
        foreach (var (name, byEnum, byText) in cases)
        {
            var expected = await IdsAsync(tag, byText);
            try
            {
                var got = await IdsAsync(tag, byEnum);
                if (!got.SequenceEqual(expected))
                    failures.Add($"{name}: [{string.Join(",", got)}], the name gives [{string.Join(",", expected)}]");
            }
            catch (Exception ex)
            {
                failures.Add($"{name}: {ex.GetType().Name}: {ex.Message.Split('\n')[0]}");
            }
        }
        failures.Should().BeEmpty(string.Join("; ", failures));
    }

    private async Task<List<long>> IdsAsync(string tag, Expression<Func<EnumComparisonProps, bool>> filter)
        => (await Redb.Query<EnumComparisonProps>().Where(p => p.Tag == tag).Where(filter).ToListAsync())
            .Select(o => o.Id).OrderBy(id => id).ToList();
}
