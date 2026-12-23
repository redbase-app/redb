using redb.Core.Attributes;

namespace redb.Tests.Integration.Models;

/// <summary>A double field and a moment asked with lists of values (DoubleListTestsBase).</summary>
[RedbScheme("DoubleListRow")]
public class DoubleListRowProps
{
    public string Tag { get; set; } = "";
    public double Value { get; set; }
    public DateTimeOffset At { get; set; }
}
