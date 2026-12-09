using System;

namespace redb.Core.Exceptions;

/// <summary>
/// A dictionary key is longer than the provider's <c>_array_index</c> column holds. SQL Server declares the column
/// <c>NVARCHAR(430)</c> (the index key width); PostgreSQL and SQLite have no bound and never raise this. The save
/// refuses before any row is written, so nothing stored changes.
/// </summary>
public class RedbDictionaryKeyTooLongException : InvalidOperationException
{
    /// <summary>Id of the object whose dictionary was rejected (0 or a temporary id for a new object).</summary>
    public long ObjectId { get; }

    /// <summary>Name of the dictionary property.</summary>
    public string Property { get; }

    /// <summary>Length of the serialized key, in UTF-16 code units.</summary>
    public int Length { get; }

    /// <summary>The provider's bound, in UTF-16 code units.</summary>
    public int Limit { get; }

    public RedbDictionaryKeyTooLongException(long objectId, string property, int length, int limit)
        : base($"object id={objectId}: a key of dictionary '{property}' is {length} characters, " +
               $"the limit on this provider is {limit}. Use a shorter key.")
    {
        ObjectId = objectId;
        Property = property;
        Length = length;
        Limit = limit;
    }
}
