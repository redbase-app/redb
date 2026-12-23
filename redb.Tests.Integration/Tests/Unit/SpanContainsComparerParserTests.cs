using System.Linq.Expressions;
using redb.Core.Query.Parsing;
using redb.Core.Query.QueryExpressions;

namespace redb.Tests.Integration.Tests.Unit;

/// <summary>
/// <c>array.Contains(p.Field)</c> over an array of a nullable value type: C# 14 binds it to the span overload of
/// <c>MemoryExtensions.Contains</c> that takes a comparer (a nullable value type is not <c>IEquatable</c>), with the
/// default null comparer as the third argument. It parses to the IN of the two-argument form. No database required.
/// </summary>
public class SpanContainsComparerParserTests
{
    private sealed class TagProps
    {
        public long? Tag { get; set; }
    }

    private readonly FilterExpressionParser _parser = new();

    [Fact]
    public void ANullableArrayContains_WithTheDefaultComparer_ParsesToIn()
    {
        long?[] tags = [1, 2];
        Expression<Func<TagProps, bool>> expr = p => tags.Contains(p.Tag);

        var result = _parser.ParseFilter(expr);

        var @in = Assert.IsType<InExpression>(result);
        Assert.Equal("Tag", @in.Property.Name);
        Assert.Equal(new object[] { 1L, 2L }, @in.Values);
    }

#if NET10_0_OR_GREATER // the span overload with a comparer exists from .NET 10 on
    [Fact]
    public void ANullableArrayContains_WithAComparerGiven_IsRefused()
    {
        long?[] tags = [1, 2];
        var comparer = EqualityComparer<long?>.Default;
        Expression<Func<TagProps, bool>> expr = p => MemoryExtensions.Contains(tags, p.Tag, comparer);

        Assert.Throws<NotSupportedException>(() => _parser.ParseFilter(expr));
    }
#endif
}
