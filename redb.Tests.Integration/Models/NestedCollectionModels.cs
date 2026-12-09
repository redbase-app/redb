using System.Collections.Generic;
using redb.Core.Attributes;

namespace redb.Tests.Integration.Models;

// A collection directly inside a collection, and a multi-dimensional array: the scheme sync refuses them. The refused
// classes carry no [RedbScheme], so that the start of a test service, which syncs every [RedbScheme] class it finds,
// does not meet them; their scheme name is the full class name.

public class NestedListOfListsProps
{
    public List<List<int>>? Value { get; set; }
}

public class NestedJaggedArrayProps
{
    public int[][]? Value { get; set; }
}

public class NestedListOfArraysProps
{
    public List<int[]>? Value { get; set; }
}

public class NestedListOfDictionariesProps
{
    public List<Dictionary<string, int>>? Value { get; set; }
}

public class NestedArrayOfDictionariesProps
{
    public Dictionary<string, int>[]? Value { get; set; }
}

public class NestedDictionaryOfListsProps
{
    public Dictionary<string, List<int>>? Value { get; set; }
}

public class NestedDictionaryOfDictionariesProps
{
    public Dictionary<string, Dictionary<string, int>>? Value { get; set; }
}

public class NestedMultidimensionalArrayProps
{
    public int[,]? Value { get; set; }
}

/// <summary>A refused property below a class element of a collection: the sync walks into the element class.</summary>
public class NestedInsideElementProps
{
    public List<NestedGridHolder>? Items { get; set; }
}

public class NestedGridHolder
{
    public string Name { get; set; } = "";
    public List<List<int>>? Grid { get; set; }
}

// Allowed and pinned: byte[] as an element or value is one value; a collection inside a class element is stored.

[RedbScheme("TestNestedBytesCollections")]
public class NestedBytesCollectionsProps
{
    public List<byte[]>? Chunks { get; set; }
    public Dictionary<string, byte[]>? Blobs { get; set; }
}

[RedbScheme("TestNestedCollectionInElement")]
public class NestedCollectionInElementProps
{
    public List<NestedTaggedItem>? Items { get; set; }
    public Dictionary<string, NestedTaggedItem>? ByKey { get; set; }
}

public class NestedTaggedItem
{
    public string Name { get; set; } = "";
    public List<string>? Tags { get; set; }
    public Dictionary<string, int>? Scores { get; set; }
}

// The shapes 4.8.0 synced such properties to: a collection of String (of Long for int[,]) with no children. A scheme
// synced from these stands for one synced by 4.8.0; a save of the refused class against it must refuse too.

[RedbScheme("TestNestedSaveGuardList")]
public class NestedSaveGuardListShape
{
    public List<string>? Value { get; set; }
}

[RedbScheme("TestNestedSaveGuardDictionary")]
public class NestedSaveGuardDictionaryShape
{
    public Dictionary<string, string>? Value { get; set; }
}

[RedbScheme("TestNestedSaveGuardGrid")]
public class NestedSaveGuardGridShape
{
    public List<int>? Value { get; set; }
}
