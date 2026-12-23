using redb.Core;
using redb.Core.Query.Aggregation;
using redb.Tests.Integration.Helpers;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// HAVING-clause regression suite for GroupBy and GroupByArray queries.
///
/// Runs on all six hosts (PostgreSQL, SQL Server, SQLite; Free and Pro). SQL Server Free joined on
/// 2026-09-24: until then it had no HAVING at all - the provider passed NULL and every group came back -
/// and the missing wrapper is why nobody saw it.
///
/// The seeded fixture is shared across tests; cleanup is performed once at
/// fixture init. To stay stable against accumulated rows the assertions use
/// thresholds (<c>&gt; 0</c>, <c>&gt; 1_000_000</c>) rather than exact counts.
/// </summary>
public abstract class GroupByHavingTestsBase
{
    protected readonly IRedbService Redb;

    protected GroupByHavingTestsBase(IRedbService redb) => Redb = redb;

    // Queries read only the objects their test seeded: other test classes share the database and may leave
    // employees without salary or department behind.
    private redb.Core.Query.IRedbQueryable<EmployeeProps> Seeded(List<long> ids)
        => Redb.Query<EmployeeProps>().WhereRedb(o => ids.Contains(o.Id));

    private Task<List<long>> SeedAsync() => TestDataFactory.SeedEmployees(Redb, 20);

    // ──────────────────────────────────────────────────────────────────
    //  Regular GroupBy + HAVING
    // ──────────────────────────────────────────────────────────────────

    [Fact]
    public async Task GroupBy_Having_CountGt_PassThrough()
    {
        var ids = await SeedAsync();

        var results = await Seeded(ids)
            .GroupBy(e => e.Department)
            .Having(g => Agg.Count(g) > 0)
            .SelectAsync(g => new
            {
                Department = g.Key,
                Count = Agg.Count(g)
            });

        results.Should().NotBeEmpty();
        results.Should().AllSatisfy(r =>
        {
            r.Department.Should().NotBeNullOrEmpty();
            r.Count.Should().BeGreaterThan(0);
        });
    }


    [Fact]
    public async Task Having_Branching_DoesNotContaminateSiblingQueries()
    {
        // G-4 (ревью 2026-09-03): Having мутировал this - ветвление заражало сестринскую
        // ветку обоими предикатами.
        var ids = await SeedAsync();
        var grouped = Seeded(ids).GroupBy(e => e.Department);
        var strict = grouped.Having(g => Agg.Count(g) > 1_000_000);
        var loose = grouped.Having(g => Agg.Count(g) > 0);

        var looseRows = await loose.SelectAsync(g => new { Department = g.Key, Cnt = Agg.Count(g) });
        looseRows.Should().NotBeEmpty("предикат сестринской ветки не должен протекать в эту");

        var strictRows = await strict.SelectAsync(g => new { Department = g.Key, Cnt = Agg.Count(g) });
        strictRows.Should().BeEmpty();
    }

    [Fact]
    public async Task Having_NullConstant_IsLoud()
    {
        // G-5 (ревью 2026-09-03): null-константа превращалась в СТРОКУ "null".
        var ids = await SeedAsync();
        long? nothing = null;
        var act = async () => await Seeded(ids)
            .GroupBy(e => e.Department)
            .Having(g => Agg.Count(g) == nothing)
            .SelectAsync(g => new { g.Key });

        await act.Should().ThrowAsync<NotSupportedException>(
            "сравнение с текстом \"null\" - тихо неверный результат");
    }

    [Fact]
    public async Task GroupBy_Having_CountGt_FiltersAll()
    {
        var ids = await SeedAsync();

        var results = await Seeded(ids)
            .GroupBy(e => e.Department)
            .Having(g => Agg.Count(g) > 1_000_000)
            .SelectAsync(g => new
            {
                Department = g.Key,
                Count = Agg.Count(g)
            });

        results.Should().BeEmpty();
    }

    [Fact]
    public async Task GroupBy_Having_SumSalary_Threshold()
    {
        var ids = await SeedAsync();

        var results = await Seeded(ids)
            .GroupBy(e => e.Department)
            .Having(g => Agg.Sum(g, e => e.Salary) > 0m)
            .SelectAsync(g => new
            {
                Department = g.Key,
                Total = Agg.Sum(g, e => e.Salary)
            });

        results.Should().NotBeEmpty();
        results.Should().AllSatisfy(r => r.Total.Should().BeGreaterThan(0m));
    }

    [Fact]
    public async Task GroupBy_Having_AndCombinator()
    {
        var ids = await SeedAsync();

        var results = await Seeded(ids)
            .GroupBy(e => e.Department)
            .Having(g => Agg.Count(g) > 0 && Agg.Average(g, e => e.Age) > 0.0)
            .SelectAsync(g => new
            {
                Department = g.Key,
                C = Agg.Count(g)
            });

        results.Should().NotBeEmpty();
    }

    [Fact]
    public async Task GroupBy_Having_OrCombinator()
    {
        var ids = await SeedAsync();

        var results = await Seeded(ids)
            .GroupBy(e => e.Department)
            .Having(g => Agg.Count(g) > 1_000_000 || Agg.Count(g) > 0)
            .SelectAsync(g => new
            {
                Department = g.Key,
                C = Agg.Count(g)
            });

        results.Should().NotBeEmpty();
    }

    [Fact]
    public async Task GroupBy_Having_NotCombinator()
    {
        var ids = await SeedAsync();

        var results = await Seeded(ids)
            .GroupBy(e => e.Department)
            .Having(g => !(Agg.Count(g) > 1_000_000))
            .SelectAsync(g => new
            {
                Department = g.Key,
                C = Agg.Count(g)
            });

        results.Should().NotBeEmpty();
    }

    // ──────────────────────────────────────────────────────────────────
    //  Array GroupBy + HAVING (Phase 2.G.3)
    // ──────────────────────────────────────────────────────────────────

    [Fact]
    public async Task GroupByArray_Having_CountGt_PassThrough()
    {
        var ids = await SeedAsync();

        var results = await Seeded(ids)
            .GroupByArray(e => e.Contacts!, c => c.Type)
            .Having(g => Agg.Count(g) > 0)
            .SelectAsync(g => new
            {
                Type = g.Key,
                Count = Agg.Count(g)
            });

        results.Should().NotBeEmpty();
        results.Should().AllSatisfy(r =>
        {
            r.Type.Should().NotBeNullOrEmpty();
            r.Count.Should().BeGreaterThan(0);
        });
        results.Select(r => r.Type).Should()
            .Contain("email", "TestContact.Type=email group must survive HAVING");
        results.Select(r => r.Type).Should()
            .Contain("phone", "TestContact.Type=phone group must survive HAVING");
    }

    [Fact]
    public async Task GroupByArray_Having_CountGt_FiltersAll()
    {
        var ids = await SeedAsync();

        var results = await Seeded(ids)
            .GroupByArray(e => e.Contacts!, c => c.Type)
            .Having(g => Agg.Count(g) > 1_000_000)
            .SelectAsync(g => new
            {
                Type = g.Key,
                Count = Agg.Count(g)
            });

        results.Should().BeEmpty();
    }

    [Fact]
    public async Task GroupByArray_Having_OnAnItemField_FiltersTheGroups()
    {
        // The HAVING aggregates an item field the select does not read. SQL Server Free wrote it as
        // MAX([Value]) - a column the query does not have - and failed.
        var ids = await SeedAsync();

        var results = await Seeded(ids)
            .GroupByArray(e => e.Contacts!, c => c.Type)
            .Having(g => Agg.Max(g, c => c.Value) == "no-such-contact-value")
            .SelectAsync(g => new { Type = g.Key, Count = Agg.Count(g) });

        results.Should().BeEmpty("no contact has that value, so no group's maximum equals it");
    }

    [Fact]
    public async Task GroupByArray_Having_OnAnItemField_KeepsTheMatchingGroups()
    {
        // The same field in the select and in the HAVING: both read one joined column.
        var ids = await SeedAsync();

        var results = await Seeded(ids)
            .GroupByArray(e => e.Contacts!, c => c.Type)
            .Having(g => Agg.Max(g, c => c.Value) != "no-such-contact-value")
            .SelectAsync(g => new { Type = g.Key, MaxValue = Agg.Max(g, c => c.Value) });

        results.Select(r => r.Type).Should().Contain(new[] { "email", "phone" });
        results.Should().AllSatisfy(r => r.MaxValue.Should().NotBeNullOrEmpty());
    }

    [Fact]
    public async Task GroupByArray_Having_AndCombinator()
    {
        var ids = await SeedAsync();

        var results = await Seeded(ids)
            .GroupByArray(e => e.Contacts!, c => c.Type)
            .Having(g => Agg.Count(g) > 0 && Agg.Count(g) < 1_000_000)
            .SelectAsync(g => new
            {
                Type = g.Key,
                Count = Agg.Count(g)
            });

        results.Should().NotBeEmpty();
    }

    [Fact]
    public async Task GroupByArray_Having_OrCombinator()
    {
        var ids = await SeedAsync();

        var results = await Seeded(ids)
            .GroupByArray(e => e.Contacts!, c => c.Type)
            .Having(g => Agg.Count(g) > 1_000_000 || Agg.Count(g) > 0)
            .SelectAsync(g => new
            {
                Type = g.Key,
                Count = Agg.Count(g)
            });

        results.Should().NotBeEmpty();
    }

    [Fact]
    public async Task GroupByArray_Having_NotCombinator()
    {
        var ids = await SeedAsync();

        var results = await Seeded(ids)
            .GroupByArray(e => e.Contacts!, c => c.Type)
            .Having(g => !(Agg.Count(g) > 1_000_000))
            .SelectAsync(g => new
            {
                Type = g.Key,
                Count = Agg.Count(g)
            });

        results.Should().NotBeEmpty();
    }

    // ──────────────────────────────────────────────────────────────────
    //  Array GroupBy WITHOUT HAVING (regression for PVT/inline migration)
    //
    //  Verifies that array GroupBy aggregation works when no HAVING clause
    //  is provided. Historically this path bypassed PVT/inline SQL and went
    //  to the legacy `aggregate_array_grouped` SQL function. After the
    //  migration both branches (HAVING + no-HAVING) share the same code
    //  path; these tests guard against regressions in that change.
    // ──────────────────────────────────────────────────────────────────

    [Fact]
    public async Task GroupByArray_NoHaving_CountOnly()
    {
        var ids = await SeedAsync();

        var results = await Seeded(ids)
            .GroupByArray(e => e.Contacts!, c => c.Type)
            .SelectAsync(g => new
            {
                Type = g.Key,
                Count = Agg.Count(g)
            });

        results.Should().NotBeEmpty();
        results.Should().AllSatisfy(r =>
        {
            r.Type.Should().NotBeNullOrEmpty();
            r.Count.Should().BeGreaterThan(0);
        });
        results.Select(r => r.Type).Should()
            .Contain("email", "TestContact.Type=email group must be present without HAVING");
        results.Select(r => r.Type).Should()
            .Contain("phone", "TestContact.Type=phone group must be present without HAVING");
    }

    [Fact]
    public async Task GroupByArray_NoHaving_MultipleAggregates()
    {
        var ids = await SeedAsync();

        var results = await Seeded(ids)
            .GroupByArray(e => e.Contacts!, c => c.Type)
            .SelectAsync(g => new
            {
                Type = g.Key,
                Count = Agg.Count(g),
                MinValue = Agg.Min(g, c => c.Value),
                MaxValue = Agg.Max(g, c => c.Value)
            });

        results.Should().NotBeEmpty();
        results.Should().AllSatisfy(r =>
        {
            r.Type.Should().NotBeNullOrEmpty();
            r.Count.Should().BeGreaterThan(0);
        });
    }

    [Fact]
    public async Task GroupBy_Having_ConditionalCount()
    {
        var ids = await SeedAsync();
        var objects = await Seeded(ids).ToListAsync();

        var rows = await Seeded(ids)
            .GroupBy(e => e.Department)
            .Having(g => Agg.Count(g, e => e.IsRemote) >= 2)
            .SelectAsync(g => new { Dept = g.Key, C = Agg.Count(g) });

        var expected = objects.GroupBy(o => o.Props.Department).Where(g => g.Count(o => o.Props.IsRemote) >= 2).Select(g => g.Key);
        rows.Select(r => r.Dept).Should().BeEquivalentTo(expected);
    }

    [Fact]
    public async Task GroupBy_Having_ThenWindow_RunsOverTheGroupsThatPass()
    {
        // A18: WithWindow did not receive the HAVING, so every group came back.
        var ids = await SeedAsync();

        var none = await Seeded(ids)
            .GroupBy(e => e.Department)
            .Having(g => Agg.Count(g) > 1_000_000)
            .WithWindow(w => w.OrderBy(g => g.Key))
            .SelectAsync(g => new { Dept = g.Key, Row = Win.RowNumber() });
        none.Should().BeEmpty();

        var objects = await Seeded(ids).ToListAsync();
        var some = await Seeded(ids)
            .GroupBy(e => e.Department)
            .Having(g => Agg.Count(g, e => e.IsRemote) >= 2)
            .WithWindow(w => w.OrderBy(g => g.Key))
            .SelectAsync(g => new { Dept = g.Key, Row = Win.RowNumber() });
        var expected = objects.GroupBy(o => o.Props.Department).Where(g => g.Count(o => o.Props.IsRemote) >= 2).Select(g => g.Key);
        some.Select(r => r.Dept).Should().BeEquivalentTo(expected);
        some.Select(r => r.Row).Should().BeEquivalentTo(Enumerable.Range(1, some.Count).Select(i => (long)i));
    }

    /// <summary>
    /// A value on the left of a HAVING comparison compares as written: 'limit &lt; Sum' keeps the groups above the limit.
    /// The limit is the middle sum of the seeded groups, so the groups above and below it differ.
    /// </summary>
    [Fact]
    public async Task GroupBy_Having_AValueOnTheLeft_ComparesAsWritten()
    {
        var ids = await SeedAsync();
        var sums = (await Seeded(ids).ToListAsync()).GroupBy(o => o.Props.Department)
            .ToDictionary(g => g.Key, g => g.Sum(o => o.Props.Salary));
        var limit = sums.Values.OrderBy(s => s).ElementAt(sums.Count / 2);

        var above = await Seeded(ids).GroupBy(e => e.Department)
            .Having(g => limit < Agg.Sum(g, e => e.Salary))
            .SelectAsync(g => new { Dept = g.Key });
        var notAbove = await Seeded(ids).GroupBy(e => e.Department)
            .Having(g => limit >= Agg.Sum(g, e => e.Salary))
            .SelectAsync(g => new { Dept = g.Key });

        above.Select(r => r.Dept).Should().BeEquivalentTo(sums.Where(p => limit < p.Value).Select(p => p.Key));
        notAbove.Select(r => r.Dept).Should().BeEquivalentTo(sums.Where(p => limit >= p.Value).Select(p => p.Key));
    }

    /// <summary>
    /// A value on the left in the condition of Agg.Count compares as written: '30 &lt; e.Age' counts the older ones.
    /// </summary>
    [Fact]
    public async Task GroupBy_AggCountCondition_AValueOnTheLeft_ComparesAsWritten()
    {
        var ids = await SeedAsync();
        var objects = await Seeded(ids).ToListAsync();

        var rows = await Seeded(ids).GroupBy(e => e.Department)
            .SelectAsync(g => new { Dept = g.Key, Older = Agg.Count(g, e => 30 < e.Age), Younger = Agg.Count(g, e => 30 >= e.Age) });

        rows.Select(r => (r.Dept, r.Older, r.Younger)).Should().BeEquivalentTo(objects.GroupBy(o => o.Props.Department)
            .Select(g => (g.Key, g.Count(o => 30 < o.Props.Age), g.Count(o => 30 >= o.Props.Age))));
    }
}
