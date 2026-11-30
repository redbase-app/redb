using redb.Core.Attributes;

namespace redb.Tests.Integration.Models;

/// <summary>The value class of the dictionaries of <see cref="DictionaryKeyProps"/>.</summary>
public class KeyedEntry
{
    public string Name { get; set; } = string.Empty;
    public int Rank { get; set; }
}

/// <summary>Dictionaries whose value is a class, one per key type, for a filter on a field of an entry.</summary>
[RedbScheme("TestDictionaryKeys")]
public class DictionaryKeyProps
{
    public string Marker { get; set; } = string.Empty;
    public Dictionary<string, KeyedEntry>? ByText { get; set; }
    public Dictionary<int, KeyedEntry>? ByNumber { get; set; }
    public Dictionary<(int Year, string Quarter), KeyedEntry>? ByTuple { get; set; }
    public Dictionary<bool, KeyedEntry>? ByFlag { get; set; }
    public Dictionary<DateTime, KeyedEntry>? ByDate { get; set; }
    public Dictionary<double, KeyedEntry>? ByRatio { get; set; }
}
