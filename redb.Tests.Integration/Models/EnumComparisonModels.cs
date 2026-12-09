using redb.Core.Attributes;

namespace redb.Tests.Integration.Models;

public enum ComparisonShade { Red, Green, Blue }

/// <summary>
/// An enum field, nullable and not, each with a text twin holding the name the enum is stored by: a filter on the enum
/// must return the ids the same filter on the twin returns.
/// </summary>
[RedbScheme("TestEnumComparison")]
public class EnumComparisonProps
{
    public string Tag { get; set; } = string.Empty;
    public ComparisonShade? Maybe { get; set; }
    public string? MaybeName { get; set; }
    public ComparisonShade Always { get; set; }
    public string AlwaysName { get; set; } = string.Empty;
}
