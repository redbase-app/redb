using System;

namespace redb.Core.Exceptions;

/// <summary>
/// A property is declared with a collection type that redb does not store: <c>HashSet&lt;T&gt;</c>,
/// <c>ISet&lt;T&gt;</c>, <c>ObservableCollection&lt;T&gt;</c>, <c>Queue&lt;T&gt;</c>, <c>Stack&lt;T&gt;</c>,
/// <c>IReadOnlyList&lt;T&gt;</c>, <c>SortedDictionary&lt;K, V&gt;</c>, <c>IReadOnlyDictionary&lt;K, V&gt;</c> or any other
/// collection outside <see cref="SupportedTypes"/>. Before, such a property was stored as one text value holding the name
/// of its type, and the object could not be loaded afterwards. The scheme sync refuses such a property before it writes
/// anything; a save that meets a collection in a single-value property (a scheme synced before the refusal existed)
/// refuses before any row is deleted or written. A class of the application that implements IEnumerable is a class and
/// is not refused.
/// </summary>
public class RedbUnsupportedCollectionException : Exception
{
    /// <summary>The collection types redb stores, as the refusal text lists them.</summary>
    public const string SupportedTypes =
        "T[], List<T>, IList<T>, ICollection<T>, IEnumerable<T>, Dictionary<TKey, TValue> and IDictionary<TKey, TValue>";

    /// <summary>The class (or scheme) that declares the property.</summary>
    public string OwnerName { get; }

    /// <summary>The property.</summary>
    public string PropertyName { get; }

    /// <summary>The declared type of the property, or the type the save met in it, in C# notation.</summary>
    public string PropertyTypeName { get; }

    /// <summary>Refusal of a declared property type, at the scheme sync.</summary>
    public RedbUnsupportedCollectionException(Type ownerType, string propertyName, Type propertyType)
        : this(RedbNestedCollectionException.Display(ownerType), propertyName,
            RedbNestedCollectionException.Display(propertyType), atSave: false)
    {
    }

    /// <summary>Refusal at a save: the single-value property holds a collection of <paramref name="foundType"/>.</summary>
    public RedbUnsupportedCollectionException(string ownerName, string propertyName, Type foundType)
        : this(ownerName, propertyName, RedbNestedCollectionException.Display(foundType), atSave: true)
    {
    }

    private RedbUnsupportedCollectionException(string ownerName, string propertyName, string typeName, bool atSave)
        : base((atSave
                   ? $"The save is refused: the property '{ownerName}.{propertyName}' holds a collection of type '{typeName}'. "
                   : $"The property '{ownerName}.{propertyName}' of type '{typeName}' is refused. ") +
               $"redb stores a collection property declared as {SupportedTypes}; any other collection type would be " +
               "written as the name of its type and the object could not be loaded. Declare the property as one of " +
               "these types, for example List<T> for a set, a queue or a stack and Dictionary<TKey, TValue> for a " +
               "sorted or read-only dictionary.")
    {
        OwnerName = ownerName;
        PropertyName = propertyName;
        PropertyTypeName = typeName;
    }
}
