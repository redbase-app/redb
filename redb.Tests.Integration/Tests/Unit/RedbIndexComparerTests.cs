using redb.Core.Models;

namespace redb.Tests.Integration.Tests.Unit;

/// <summary>The comparison of expected indexes with the catalog (RedbIndexComparer), and the one-line form of a statement.</summary>
public class RedbIndexComparerTests
{
    private static RedbExpectedIndex Expected(string name, string[] key, string[]? include = null, bool unique = false)
        => new(name, "_values", unique, key, include ?? [], $"CREATE INDEX {name}");

    private static RedbIndexShape Actual(string name, string[] key, string[]? include = null, bool unique = false, bool valid = true)
        => new() { Name = name, Table = "_values", KeyColumns = key, IncludedColumns = include ?? [], IsUnique = unique, IsValid = valid };

    [Fact]
    public void Reports_Missing_Invalid_Differs_AndNothingForTheRest()
    {
        var expected = new[]
        {
            Expected("IX_a", ["_id_structure", "_array_index"]),
            Expected("IX_b", ["_id_object"]),
            Expected("IX_c", ["_id_structure", "_id_object"], ["_long", "_double"]),
            Expected("IX_d", ["_id_structure", "_id_object"]),
            Expected("IX_e", ["_id_object"], unique: true),
        };
        var actual = new[]
        {
            Actual("ix_b", ["_ID_OBJECT"]),                                   // same, by name and columns, any case
            Actual("IX_c", ["_id_structure", "_id_object"], ["_double", "_long"]), // INCLUDE is a set
            Actual("IX_d", ["_id_object", "_id_structure"]),                   // key order differs
            Actual("IX_e", ["_id_object"], valid: false),                      // INVALID
            Actual("IX_mine", ["_note"]),                                      // an index of the operator: not reported
        };

        var report = RedbIndexComparer.Compare(expected, actual);

        report.ExpectedCount.Should().Be(5);
        report.Findings.Select(f => (f.Name, f.State)).Should().BeEquivalentTo(new[]
        {
            ("IX_a", RedbIndexState.Missing),
            ("IX_d", RedbIndexState.Differs),
            ("IX_e", RedbIndexState.Invalid),
        });
        report.Repairable.Select(f => f.Name).Should().BeEquivalentTo(["IX_a", "IX_e"]);
    }

    [Fact]
    public void Uniqueness_IsPartOfTheShape()
    {
        var report = RedbIndexComparer.Compare([Expected("IX_u", ["_id"], unique: true)], [Actual("IX_u", ["_id"])]);
        report.Findings.Single().State.Should().Be(RedbIndexState.Differs);
    }

    [Fact]
    public void Finding_SaysWhatTheIndexServes()
    {
        var report = RedbIndexComparer.Compare([Expected("IX__values__array_key", ["_id_structure", "_array_index"])], []);
        report.Findings.Single().ToString().Should().Contain("Missing").And.Contain("dictionary key");
        RedbIndexPurpose.Of("IX__values__structure_long_object").Should().Contain("long");
    }

    [Fact]
    public void OneLine_CollapsesWhitespace_OutsideQuotedText()
    {
        RedbExpectedIndex.OneLine("CREATE INDEX \"IX  a\"\r\n    ON _values (_id)\n  WHERE _s = 'a  b'")
            .Should().Be("CREATE INDEX \"IX  a\" ON _values (_id) WHERE _s = 'a  b'");
        RedbExpectedIndex.OneLine("CREATE INDEX [IX  b]   ON [dbo].[_values]  ([_id])")
            .Should().Be("CREATE INDEX [IX  b] ON [dbo].[_values] ([_id])");
    }

    [Fact]
    public void RepairResult_TheFourParameterConstructorOf480_StillBuilds_WithNoDuplicates()
        => new RedbIndexRepairResult([], [], [], null).Duplicates.Should().BeEmpty();

    private const string DateModifyScript = "rebuild_objects_indexes_without_date_modify.sql";

    private static RedbExpectedIndex ObjectsIndex(string name, string[] key, string[]? include = null)
        => new(name, "_objects", false, key, include ?? [], $"CREATE INDEX {name}");

    private static RedbIndexShape ObjectsShape(string name, string[] key, string[]? include = null)
        => new() { Name = name, Table = "_objects", KeyColumns = key, IncludedColumns = include ?? [] };

    [Theory]
    [InlineData("IX__objects__parent_id_descendant_lookup")]
    [InlineData("IX__objects__scheme_parent_date_create")]
    [InlineData("IX__objects__scheme_parent_owner")]
    public void Differs_OnlyByDateModifyInInclude_NamesTheRebuildScript(string name)
    {
        var report = RedbIndexComparer.Compare(
            [ObjectsIndex(name, ["_id_scheme", "_id_parent"], ["_id", "_id_owner", "_date_create"])],
            [ObjectsShape(name, ["_id_scheme", "_id_parent"], ["_id", "_id_owner", "_date_create", "_date_modify"])]);

        var finding = report.Findings.Single();
        finding.State.Should().Be(RedbIndexState.Differs);
        finding.ToString().Should().Contain("sql/maintenance/" + DateModifyScript);
    }

    [Fact]
    public void Differs_OnlyByDateModifyInTheKey_SqliteShape_NamesTheRebuildScript()
    {
        const string name = "IX__objects__scheme_parent_owner";
        var report = RedbIndexComparer.Compare(
            [ObjectsIndex(name, ["_id_scheme", "_id_parent", "_id", "_id_owner", "_date_create", "_name"])],
            [ObjectsShape(name, ["_id_scheme", "_id_parent", "_id", "_id_owner", "_date_create", "_date_modify", "_name"])]);

        report.Findings.Single().ToString().Should().Contain(DateModifyScript);
    }

    [Fact]
    public void Differs_OtherwiseOrOnAnotherIndex_HasNoRebuildHint()
    {
        var report = RedbIndexComparer.Compare(
            [
                ObjectsIndex("IX__objects__scheme_parent_owner", ["_id_scheme", "_id_parent"], ["_id", "_name"]),
                ObjectsIndex("IX__objects__other", ["_id_scheme"], ["_id"]),
            ],
            [
                ObjectsShape("IX__objects__scheme_parent_owner", ["_id_scheme", "_id_parent"], ["_id", "_date_modify"]),
                ObjectsShape("IX__objects__other", ["_id_scheme"], ["_id", "_date_modify"]),
            ]);

        report.Findings.Should().HaveCount(2);
        report.Findings.Should().OnlyContain(f => f.State == RedbIndexState.Differs && !f.ToString().Contains(DateModifyScript));
    }
}
