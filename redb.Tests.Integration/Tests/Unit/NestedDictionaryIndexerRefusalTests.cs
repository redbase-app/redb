using System.Linq.Expressions;
using redb.Core.Pro.Query;
using redb.Core.Query;
using redb.Core.Query.QueryExpressions;

namespace redb.Tests.Integration.Tests.Unit;

/// <summary>
/// A dictionary entry read through another dictionary entry (<c>D["a"]["b"]</c>) is not a chain of fields of the
/// queried object: the filter refuses it with the field path message. It used to reach the query with the outer
/// dictionary cut to the literal "Dict" in its path. One dictionary entry, with or without a field of its value, is
/// read. No database is needed: the parser decides.
/// </summary>
public class NestedDictionaryIndexerRefusalTests
{
    public class Entry
    {
        public string Name { get; set; } = "";
    }

    public class NestedDictionaryProps
    {
        public Dictionary<string, Dictionary<string, Entry>> ByGroup { get; set; } = new();
        public Dictionary<string, Dictionary<string, int>> Counts { get; set; } = new();
        public Dictionary<string, Entry> ByKey { get; set; } = new();
        public Dictionary<string, int?> Scores { get; set; } = new();
    }

    private readonly ProFilterExpressionParser _parser = new();

    [Fact]
    public void FieldOfAnEntryOfAnEntry_IsRefused()
    {
        var name = "x";
        var act = () => _parser.ParseFilter<NestedDictionaryProps>(p => p.ByGroup["a"]["b"].Name == name);

        act.Should().Throw<NotSupportedException>()
            .WithMessage(FieldPathRefusal.Message("p.ByGroup.get_Item(\"a\")"));
    }

    [Fact]
    public void SimpleValueOfAnEntryOfAnEntry_IsRefused()
    {
        var act = () => _parser.ParseFilter<NestedDictionaryProps>(p => p.Counts["a"]["b"] == 5);

        act.Should().Throw<NotSupportedException>()
            .WithMessage(FieldPathRefusal.Message("p.Counts.get_Item(\"a\")"));
    }

    [Fact]
    public void FieldOfOneEntry_IsRead()
    {
        var result = _parser.ParseFilter<NestedDictionaryProps>(p => p.ByKey["a"].Name == "x");

        var comparison = Assert.IsType<ComparisonExpression>(result);
        comparison.Property.Name.Should().Be("ByKey[a].Name");
    }

    [Fact]
    public void NullableValueOfOneEntry_IsRead()
    {
        var result = _parser.ParseFilter<NestedDictionaryProps>(p => p.Scores["a"].Value == 1);

        var comparison = Assert.IsType<ComparisonExpression>(result);
        comparison.Property.Name.Should().Be("Scores[a]");
    }
}
