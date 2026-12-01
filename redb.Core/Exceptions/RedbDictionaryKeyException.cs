using System;

namespace redb.Core.Exceptions;

/// <summary>
/// A load stopped because a stored dictionary key does not read as the key type of the class: most often an enum member
/// renamed or removed after the object was saved (an enum key is stored by its member name, so renumbering is harmless
/// but renaming is not). No entry is skipped: the object is not returned with an entry missing. Restore the member, or
/// rewrite the stored keys of the old name (<c>_values._array_index</c> of the dictionary's structure).
/// </summary>
public class RedbDictionaryKeyException : Exception
{
    /// <summary>The name of the dictionary property.</summary>
    public string Field { get; }

    /// <summary>The key as it is stored.</summary>
    public string StoredKey { get; }

    /// <summary>The key type the class declares.</summary>
    public Type KeyType { get; }

    public RedbDictionaryKeyException(string field, string storedKey, Type keyType, Exception inner)
        : base($"The stored key '{storedKey}' of the dictionary '{field}' does not read as {keyType.Name}: {inner.Message} " +
               "A member renamed or removed after the object was saved leaves keys of the old name; restore the member or " +
               "rewrite those stored keys.", inner)
    {
        Field = field;
        StoredKey = storedKey;
        KeyType = keyType;
    }
}
