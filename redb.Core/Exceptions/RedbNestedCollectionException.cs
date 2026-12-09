using System;
using System.Linq;

namespace redb.Core.Exceptions;

/// <summary>
/// A property holds a collection directly inside a collection (<c>List&lt;List&lt;T&gt;&gt;</c>, <c>T[][]</c>,
/// <c>List&lt;T[]&gt;</c>, <c>List&lt;Dictionary&lt;K, V&gt;&gt;</c>, <c>Dictionary&lt;K, List&lt;V&gt;&gt;</c>,
/// <c>Dictionary&lt;K, Dictionary&lt;K2, V&gt;&gt;</c>, <c>Dictionary&lt;K, V&gt;[]</c>) or is a multi-dimensional array
/// (<c>T[,]</c>). redb stores neither: before, each inner collection was written as the name of its type, a
/// multi-dimensional array as a flat one, and the object could not be loaded afterwards. The scheme sync refuses such a
/// property before it writes anything; a save that meets one (a scheme synced before the refusal existed) refuses
/// before any row is deleted or written. A <c>byte[]</c> element or value is a single value and is not refused.
/// Wrap the inner collection in a class: <c>List&lt;Group&gt;</c> with <c>class Group { List&lt;T&gt; Items }</c>.
/// </summary>
public class RedbNestedCollectionException : Exception
{
    /// <summary>The class (or scheme) that declares the property.</summary>
    public string OwnerName { get; }

    /// <summary>The property.</summary>
    public string PropertyName { get; }

    /// <summary>The declared type of the property, or what the save met in it, in C# notation.</summary>
    public string PropertyTypeName { get; }

    /// <summary>Refusal of a declared property type, at the scheme sync.</summary>
    public RedbNestedCollectionException(Type ownerType, string propertyName, Type propertyType)
        : this(Display(ownerType), propertyName, Display(propertyType), atSave: false)
    {
    }

    /// <summary>Refusal at a save: <paramref name="found"/> says what the save met in the property.</summary>
    public RedbNestedCollectionException(string ownerName, string propertyName, string found)
        : this(ownerName, propertyName, found, atSave: true)
    {
    }

    private RedbNestedCollectionException(string ownerName, string propertyName, string typeName, bool atSave)
        : base((atSave
                   ? $"The save is refused: the property '{ownerName}.{propertyName}' holds {typeName}. "
                   : $"The property '{ownerName}.{propertyName}' of type '{typeName}' is refused. ") +
               "redb does not store a collection directly inside a collection, nor a multi-dimensional array: the inner " +
               "collections would be written as the name of their type and the object could not be loaded. Wrap the " +
               "inner collection in a class, for example List<Group> with class Group { List<T> Items { get; set; } }, " +
               "or use a jagged layout of such classes for a multi-dimensional array.")
    {
        OwnerName = ownerName;
        PropertyName = propertyName;
        PropertyTypeName = typeName;
    }

    /// <summary>A type in C# notation: <c>List&lt;List&lt;int&gt;&gt;</c>, <c>int[,]</c>.</summary>
    public static string Display(Type type)
    {
        if (type.IsArray)
            return Display(type.GetElementType()!) + "[" + new string(',', type.GetArrayRank() - 1) + "]";
        if (Nullable.GetUnderlyingType(type) is { } underlying)
            return Display(underlying) + "?";
        if (!type.IsGenericType)
            return type.Name;
        var name = type.Name;
        var tick = name.IndexOf('`');
        if (tick >= 0)
            name = name[..tick];
        return name + "<" + string.Join(", ", type.GetGenericArguments().Select(Display)) + ">";
    }
}
