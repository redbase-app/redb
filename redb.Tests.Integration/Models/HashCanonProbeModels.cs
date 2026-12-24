using System;
using System.Collections.Generic;
using redb.Core.Attributes;

namespace redb.Tests.Integration.Models;

/// <summary>
/// Probe scheme for the hash canon collisions: values whose canon strings would coincide if the canon did not escape
/// its separators. Synced by the tests that use it, not by the fixtures.
/// </summary>
[RedbScheme(Name = "HashCanonProbe")]
public class HashCanonProbeProps
{
    public string? A { get; set; }
    public string? B { get; set; }
    public string? Label { get; set; }
    public List<string?>? Tags { get; set; }
    public Dictionary<string, string>? Dict { get; set; }
    public HashCanonPair? Inner { get; set; }
    public List<HashCanonPair>? Items { get; set; }
}

/// <summary>Probe scheme with dictionaries of a simple and of a class value.</summary>
[RedbScheme(Name = "HashCanonPairsProbe")]
public class HashCanonPairsProps
{
    public Dictionary<string, string>? Dict { get; set; }
    public Dictionary<string, HashCanonPair>? Pairs { get; set; }
}

/// <summary>A class value with two strings: a nested class and an element of a class collection.</summary>
public class HashCanonPair
{
    public string? A { get; set; }
    public string? B { get; set; }
}

/// <summary>
/// A dictionary key class with value equality and no ToString of its own: its ToString is the type name for every
/// key.
/// </summary>
public class HashCanonKey : IEquatable<HashCanonKey>
{
    public string? Code { get; set; }
    public int Rank { get; set; }

    public bool Equals(HashCanonKey? other) => other is not null && Code == other.Code && Rank == other.Rank;
    public override bool Equals(object? obj) => Equals(obj as HashCanonKey);
    public override int GetHashCode() => HashCode.Combine(Code, Rank);
}

/// <summary>Probe scheme with a dictionary keyed by a class.</summary>
[RedbScheme(Name = "HashCanonClassKeyProbe")]
public class HashCanonClassKeyProps
{
    public string? Label { get; set; }
    public Dictionary<HashCanonKey, string>? ByKey { get; set; }
}

/// <summary>Probe scheme with a dictionary keyed by a value tuple of culture-sensitive members.</summary>
[RedbScheme(Name = "HashCanonTupleKeyProbe")]
public class HashCanonTupleKeyProps
{
    public string? Label { get; set; }
    public Dictionary<(double Rate, DateTime At), string>? ByTuple { get; set; }
}
