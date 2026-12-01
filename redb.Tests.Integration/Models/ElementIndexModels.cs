using redb.Core.Attributes;
using redb.Core.Models.Entities;

namespace redb.Tests.Integration.Models;

/// <summary>
/// Arrays and lists read by index in a filter. The object's own Name and Rank share their names with the fields of
/// the elements, so a path that lost its element would compare the object's field instead.
/// </summary>
[RedbScheme("TestElementIndex")]
public class ElementIndexProps
{
    public string Marker { get; set; } = string.Empty;
    public string Name { get; set; } = string.Empty;
    public int Rank { get; set; }
    public int[]? Levels { get; set; }
    public List<string>? Tags { get; set; }
    public ElementIndexItem[]? Items { get; set; }
    public List<ElementIndexItem>? Parts { get; set; }
    public List<RedbListItem>? Statuses { get; set; }
}

public class ElementIndexItem
{
    public string Name { get; set; } = string.Empty;
    public int Rank { get; set; }
    public int? Score { get; set; }
    public ElementIndexInner? Inner { get; set; }
    public int[]? Marks { get; set; }
}

public class ElementIndexInner
{
    public string Name { get; set; } = string.Empty;
}
