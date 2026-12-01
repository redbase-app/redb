using redb.Core.Attributes;

namespace redb.Tests.Integration.Models;

/// <summary>An object with scalars, an array of simple values, an array of classes and a nested class.</summary>
[RedbScheme("Key draw", Name = "test_key_draw")]
public class KeyDrawProps
{
    public string Tag { get; set; } = "";
    public int Score { get; set; }
    public int[]? Levels { get; set; }
    public List<KeyDrawLine>? Lines { get; set; }
    public KeyDrawLine? Main { get; set; }
}

public class KeyDrawLine
{
    public string Name { get; set; } = "";
    public int Rank { get; set; }
}
