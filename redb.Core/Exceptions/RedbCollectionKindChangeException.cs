using System;

namespace redb.Core.Exceptions;

/// <summary>
/// A scheme sync refused because a property changed its collection kind (a single value, an array or a dictionary) while
/// the structure still holds values. The stored rows have the shape of the old kind and the new class would read them
/// wrong: a single value would come back as an empty array, an array as null, the positions of an array as dictionary
/// keys. The values would then be lost at the next save. Nothing is converted. The sync stops at this property; the
/// properties synced before it are complete, and the scheme keeps its stored version, so the next start tries again.
/// </summary>
public class RedbCollectionKindChangeException : Exception
{
    /// <summary>The scheme of the property.</summary>
    public string SchemeName { get; }

    /// <summary>The property as its structure names it.</summary>
    public string PropertyName { get; }

    /// <summary>The structure that holds the values.</summary>
    public long StructureId { get; }

    /// <summary>The kind stored for the structure: "single value", "array" or "dictionary".</summary>
    public string StoredKind { get; }

    /// <summary>The kind the class declares.</summary>
    public string DeclaredKind { get; }

    public RedbCollectionKindChangeException(string schemeName, string propertyName, long structureId, string storedKind, string declaredKind)
        : base($"The sync of scheme '{schemeName}' is refused: the property '{propertyName}' (structure {structureId}) is stored " +
               $"as {Article(storedKind)} and the class declares {Article(declaredKind)}, while the database holds values of it. " +
               "redb does not convert values between collection kinds, and the new class would read the stored ones wrong. " +
               "Give the new shape a new property name (the old one keeps its values until it is removed), or move the " +
               "values by hand before the upgrade and remove the old ones.")
    {
        SchemeName = schemeName;
        PropertyName = propertyName;
        StructureId = structureId;
        StoredKind = storedKind;
        DeclaredKind = declaredKind;
    }

    private static string Article(string kind) => kind == "array" ? "an array" : "a " + kind;
}
