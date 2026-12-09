using redb.Core.Attributes;

namespace redb.Tests.Integration.Models;

/// <summary>A list field and a label, in a scheme of its own.</summary>
[RedbScheme("TestElementFoldOrder")]
public class ElementFoldOrderProps
{
    public string? Label { get; set; }
    public List<string>? Tags { get; set; }
}

/// <summary>A dictionary field, in a scheme of its own.</summary>
[RedbScheme("TestElementFoldOrderDict")]
public class ElementFoldOrderDictProps
{
    public Dictionary<string, string>? Codes { get; set; }
}
