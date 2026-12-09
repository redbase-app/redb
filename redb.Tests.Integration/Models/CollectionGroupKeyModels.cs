using redb.Core.Attributes;

namespace redb.Tests.Integration.Models;

/// <summary>A list field, an array of numbers, lists of dates and flags and the number of the group its list belongs to, in a scheme of its own.</summary>
[RedbScheme("TestCollectionGroupKey")]
public class CollectionGroupKeyProps
{
    public string? Label { get; set; }
    public int Mark { get; set; }
    public List<string>? Tags { get; set; }
    public int[]? Numbers { get; set; }
    public List<DateTime>? Days { get; set; }
    public List<bool>? Flags { get; set; }
}

/// <summary>A dictionary field and the number of the group its dictionary belongs to, in a scheme of its own.</summary>
[RedbScheme("TestCollectionGroupKeyDict")]
public class CollectionGroupKeyDictProps
{
    public string? Label { get; set; }
    public int Mark { get; set; }
    public Dictionary<string, string>? Codes { get; set; }
}
