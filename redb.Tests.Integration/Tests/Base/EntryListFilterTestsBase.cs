using System.Linq.Expressions;
using redb.Core;
using redb.Core.Models.Entities;
using redb.Tests.Integration.Helpers;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// Conditions on a list inside a dictionary entry (<c>DepartmentHistory["2024"].Projects</c>): every entry stores its
/// list under the same structure, so each object here holds another list under the key 2023, and a condition that did
/// not read the key would answer for that list. The answers are written out per object, by its number.
/// </summary>
public abstract class EntryListFilterTestsBase
{
    protected readonly IRedbService Redb;

    protected EntryListFilterTestsBase(IRedbService redb) => Redb = redb;

    // The 2024 list of each object (null: the list is null, Has2024 false: no 2024 entry) and its 2023 list.
    private static readonly (string[]? Y2024, bool Has2024, string[]? Y2023)[] Lists =
    [
        (null, true, ["p1"]), ([], true, ["p1"]), (["p1", "p2"], true, null), (["p2", "p3"], true, []), (null, false, ["p1"]), (["p1", "p3"], true, ["p1", "p2"]),
    ];

    private static Dictionary<string, TestDepartment> History(int i)
    {
        var history = new Dictionary<string, TestDepartment> { ["2023"] = new() { Name = "y23", Projects = Lists[i].Y2023! } };
        if (Lists[i].Has2024)
            history["2024"] = new() { Name = i % 2 == 0 ? "even" : "odd", Projects = Lists[i].Y2024! };
        return history;
    }

    private async Task<string> SeedEmployeesAsync()
    {
        await Redb.SyncSchemeAsync<EmployeeProps>();
        var tag = "el-" + Guid.NewGuid().ToString("N")[..8];
        for (var i = 0; i < Lists.Length; i++)
        {
            var p = TestDataFactory.CreateEmployee(i + 1, firstName: $"{tag}-{i}", department: tag).Props;
            p.DepartmentHistory = History(i);
            await Redb.SaveAsync(new RedbObject<EmployeeProps> { name = $"{tag}-{i}", Props = p });
        }
        return tag;
    }

    private async Task Same(string tag, Expression<Func<EmployeeProps, bool>> filter, int[] expected, string what)
    {
        var names = expected.Select(i => $"{tag}-{i}").ToList();
        var query = Redb.Query<EmployeeProps>().Where(e => e.Department == tag).Where(filter);
        (await query.ToListAsync()).Select(o => o.Props.FirstName).Should().BeEquivalentTo(names, what);
        (await query.CountAsync()).Should().Be(names.Count, what);
    }

    [Fact]
    public async Task Contains_ReadsThatEntry()
    {
        var tag = await SeedEmployeesAsync();
        await Same(tag, e => e.DepartmentHistory!["2024"].Projects.Contains("p1"), [2, 5], "Contains");
        await Same(tag, e => e.DepartmentHistory!["2024"].Projects.Contains("p2") || e.DepartmentHistory!["2024"].Projects.Contains("p3"), [2, 3, 5],
            "Contains || Contains");
        await Same(tag, e => e.DepartmentHistory!["2024"].Projects.Any() && !e.DepartmentHistory!["2024"].Projects.Contains("p1"), [3], "Any() && !Contains");
    }

    [Fact]
    public async Task Any_ReadsThatEntry()
    {
        var tag = await SeedEmployeesAsync();
        await Same(tag, e => e.DepartmentHistory!["2024"].Projects.Any(), [2, 3, 5], "Any()");
        await Same(tag, e => !e.DepartmentHistory!["2024"].Projects.Any(), [0, 1, 4], "!Any()");
    }

    [Fact]
    public async Task Count_ReadsThatEntry()
    {
        var tag = await SeedEmployeesAsync();
        await Same(tag, e => e.DepartmentHistory!["2024"].Projects.Length > 1, [2, 3, 5], "Length > 1");
        await Same(tag, e => e.DepartmentHistory!["2024"].Projects.Length == 0, [0, 1, 4], "Length == 0");
    }

    [Fact]
    public async Task NegationInsideOr_ReadsThatEntry()
    {
        var tag = await SeedEmployeesAsync();
        await Same(tag, e => !e.DepartmentHistory!["2024"].Projects.Contains("p1") || e.DepartmentHistory!["2024"].Projects.Length == 0,
            [0, 1, 3, 4], "!Contains || Length == 0");
        await Same(tag, e => !e.DepartmentHistory!["2024"].Projects.Any() || e.DepartmentHistory!["2024"].Projects.Contains("p3"),
            [0, 1, 3, 4, 5], "!Any() || Contains");
    }

    [Fact]
    public async Task KeyNoObjectHas_MatchesNoElement()
    {
        var tag = await SeedEmployeesAsync();
        await Same(tag, e => e.DepartmentHistory!["1999"].Projects.Contains("p1"), [], "Contains");
        await Same(tag, e => e.DepartmentHistory!["1999"].Projects.Any(), [], "Any()");
        await Same(tag, e => !e.DepartmentHistory!["1999"].Projects.Any(), [0, 1, 2, 3, 4, 5], "!Any()");
    }
}
