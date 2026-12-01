using redb.Core.Attributes;

namespace redb.Tests.Integration.Models;

/// <summary>An enum key with explicit values out of name order.</summary>
public enum KeyShade { Red = 3, Green = 1, Blue = 2 }

/// <summary>A flags enum key: a combination is stored as one key.</summary>
[Flags]
public enum KeyAccess { None = 0, Read = 1, Write = 2, Admin = 4 }

/// <summary>Dictionaries keyed by an enum, a flags enum and a nullable enum.</summary>
[RedbScheme("TestEnumKeys")]
public class EnumKeyProps
{
    public string Marker { get; set; } = string.Empty;
    public Dictionary<KeyShade, int>? ByShade { get; set; }
    public Dictionary<KeyShade, KeyedEntry>? EntryByShade { get; set; }
    public Dictionary<KeyAccess, string>? ByAccess { get; set; }
    public Dictionary<KeyShade?, int>? ByMaybeShade { get; set; }
}
