using System.Linq.Expressions;
using redb.Core;
using redb.Core.Models.Contracts;
using redb.Core.Models.Entities;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// <c>&gt;</c>, <c>&gt;=</c>, <c>&lt;</c>, <c>&lt;=</c> against a variable that holds null. In C# such a comparison is
/// false for every object, with a value or without; SQL's <c>F &gt; NULL</c> is unknown, and so is its negation
/// (README, Fields without a value). The filter finds no object either way, on both sides of the operator, on a field of
/// the props and on a field of the object (<c>DateBegin</c>); <c>== null</c> and <c>!= null</c> stay the checks for a
/// missing and a present value.
/// </summary>
public abstract class NullVariableOrderingTestsBase
{
    protected readonly IRedbService Redb;

    protected NullVariableOrderingTestsBase(IRedbService redb) => Redb = redb;

    private static readonly DateTime Day = new(2026, 3, 1, 0, 0, 0, DateTimeKind.Utc);

    /// <summary>Eight objects: every field set on half of them, missing on the other half; DateBegin likewise.</summary>
    private async Task<string> SeedAsync()
    {
        await Redb.SyncSchemeAsync<NullVariableProps>();
        var tag = "nv-" + Guid.NewGuid().ToString("N")[..8];
        var objects = Enumerable.Range(0, 8).Select(i => new RedbObject<NullVariableProps>
        {
            name = $"{tag}-{i}",
            DateBegin = i % 2 == 0 ? new DateTimeOffset(Day.AddDays(i)) : null,
            Props = new NullVariableProps
            {
                Tag = tag,
                Age = i % 2 == 0 ? i : null,
                When = i % 2 == 0 ? Day.AddDays(i) : null,
                Amount = i % 2 == 0 ? i + 0.5m : null,
            },
        }).ToList();
        await Redb.SaveAsync(objects);
        return tag;
    }

    private static IEnumerable<(string Name, Expression<Func<NullVariableProps, bool>> Filter)> PropsCases()
    {
        int? age = null; DateTime? when = null; decimal? amount = null;
        yield return ("Age > x", p => p.Age > age);
        yield return ("Age >= x", p => p.Age >= age);
        yield return ("Age < x", p => p.Age < age);
        yield return ("Age <= x", p => p.Age <= age);
        yield return ("x > Age", p => age > p.Age);
        yield return ("x <= Age", p => age <= p.Age);
        yield return ("When > x", p => p.When > when);
        yield return ("When <= x", p => p.When <= when);
        yield return ("x < When", p => when < p.When);
        yield return ("x >= When", p => when >= p.When);
        yield return ("Amount >= x", p => p.Amount >= amount);
        yield return ("Amount < x", p => p.Amount < amount);
        yield return ("x > Amount", p => amount > p.Amount);
        yield return ("x <= Amount", p => amount <= p.Amount);
        yield return ("!(Age > x)", p => !(p.Age > age));
        yield return ("!(x <= When)", p => !(when <= p.When));
    }

    private static IEnumerable<(string Name, Expression<Func<IRedbObject, bool>> Filter)> HeaderCases()
    {
        DateTimeOffset? at = null;
        yield return ("DateBegin > x", o => o.DateBegin > at);
        yield return ("DateBegin <= x", o => o.DateBegin <= at);
        yield return ("x >= DateBegin", o => at >= o.DateBegin);
        yield return ("x < DateBegin", o => at < o.DateBegin);
        yield return ("!(DateBegin > x)", o => !(o.DateBegin > at));
    }

    [Fact]
    public async Task AnOrderingComparisonWithAnEmptyVariable_FindsNothing_AsInCSharp()
    {
        var tag = await SeedAsync();
        var found = new List<string>();
        foreach (var (name, filter) in PropsCases())
        {
            var count = await Redb.Query<NullVariableProps>().Where(p => p.Tag == tag).Where(filter).CountAsync();
            found.Add($"{name}: {count}");
        }
        foreach (var (name, filter) in HeaderCases())
        {
            var count = await Redb.Query<NullVariableProps>().Where(p => p.Tag == tag).WhereRedb(filter).CountAsync();
            found.Add($"{name}: {count}");
        }

        found.Should().OnlyContain(line => line.EndsWith(": 0"), "found now: " + string.Join("; ", found));
    }

    /// <summary>A value on the left of the operator reads as written: <c>5 &gt; p.Age</c> is <c>p.Age &lt; 5</c>.</summary>
    [Fact]
    public async Task AValueOnTheLeft_ComparesAsWritten()
    {
        var tag = await SeedAsync();
        int? five = 5; var day = Day.AddDays(1); DateTimeOffset at = new(Day.AddDays(1));
        var found = new List<string>
        {
            $"5 > Age: {await Redb.Query<NullVariableProps>().Where(p => p.Tag == tag).Where(p => five > p.Age).CountAsync()} of 3",
            $"5 <= Age: {await Redb.Query<NullVariableProps>().Where(p => p.Tag == tag).Where(p => 5 <= p.Age).CountAsync()} of 1",
            $"day < When: {await Redb.Query<NullVariableProps>().Where(p => p.Tag == tag).Where(p => day < p.When).CountAsync()} of 3",
            $"at >= DateBegin: {await Redb.Query<NullVariableProps>().Where(p => p.Tag == tag).WhereRedb(o => at >= o.DateBegin).CountAsync()} of 1",
        };
        found.Should().OnlyContain(line => line.Split(": ", StringSplitOptions.None)[1].Split(" of ", StringSplitOptions.None)[0] == line.Split(" of ", StringSplitOptions.None)[1], string.Join("; ", found));
    }

    [Fact]
    public async Task EqualityWithAnEmptyVariable_StaysTheCheckForAMissingOrAPresentValue()
    {
        var tag = await SeedAsync();
        int? age = null; DateTimeOffset? at = null;

        (await Redb.Query<NullVariableProps>().Where(p => p.Tag == tag).Where(p => p.Age == age).CountAsync()).Should().Be(4);
        (await Redb.Query<NullVariableProps>().Where(p => p.Tag == tag).Where(p => p.Age != age).CountAsync()).Should().Be(4);
        (await Redb.Query<NullVariableProps>().Where(p => p.Tag == tag).WhereRedb(o => o.DateBegin == at).CountAsync()).Should().Be(4);
        (await Redb.Query<NullVariableProps>().Where(p => p.Tag == tag).WhereRedb(o => o.DateBegin != at).CountAsync()).Should().Be(4);
    }
}
