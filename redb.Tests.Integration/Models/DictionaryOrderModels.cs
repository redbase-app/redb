using redb.Core.Attributes;

namespace redb.Tests.Integration.Models;

/// <summary>Dictionaries at the top level and inside the elements of an array of classes, for the order of their entries.</summary>
[RedbScheme("TestDictionaryOrder")]
public class DictionaryOrderProps
{
    public string Tag { get; set; } = "";
    public Dictionary<string, int>? Top { get; set; }
    public Dictionary<int, string>? Numbered { get; set; }
    public DictionaryOrderRow[]? Rows { get; set; }
}

public class DictionaryOrderRow
{
    public string Name { get; set; } = "";
    public Dictionary<string, string>? Labels { get; set; }
}
