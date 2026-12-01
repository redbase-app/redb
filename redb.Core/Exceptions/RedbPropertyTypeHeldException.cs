using System;
using System.Collections.Generic;
using System.Linq;
using redb.Core.Providers.Base;

namespace redb.Core.Exceptions;

/// <summary>
/// A save refused because a property of the Props class has another type (or collection kind) than the structure stored
/// for it, and the sync did not convert it: the class's <see cref="Attributes.RedbSchemeAttribute.Version"/> is not higher
/// than the version the database recorded. Writing the property into the stored structure would put its value in the
/// wrong column, where it is lost. Nothing was written. Reads are not refused: they go through the stored type.
/// </summary>
public class RedbPropertyTypeHeldException : Exception
{
    /// <summary>The scheme of the objects.</summary>
    public string SchemeName { get; }

    /// <summary>The CLR type of the Props class.</summary>
    public Type PropsType { get; }

    /// <summary>Each property whose stored shape differs: its path, the type the class declares, the type stored.</summary>
    public IReadOnlyList<SchemeSyncProviderBase.ShapeMismatch> Properties { get; }

    public RedbPropertyTypeHeldException(string schemeName, Type propsType, IReadOnlyList<SchemeSyncProviderBase.ShapeMismatch> properties)
        : base($"Saving objects of scheme '{schemeName}' with the class '{propsType.FullName}' is refused: " +
               string.Join("; ", properties.Select(p => $"'{p.Path}' is declared {p.ClassType} and stored as {p.StoredType}")) +
               ". The sync did not convert the stored values because the class's RedbScheme.Version is not higher than the " +
               "database's. Raise RedbScheme.Version so the sync converts them, or set DefaultDestructiveSyncAtEqualVersion " +
               "on a development database.")
    {
        SchemeName = schemeName;
        PropsType = propsType;
        Properties = properties;
    }
}
