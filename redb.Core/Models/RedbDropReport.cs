using System.Collections.Generic;

namespace redb.Core.Models;

/// <summary>
/// What <see cref="Providers.ISchemeSyncProvider.DropUnknownStructuresAsync{TProps}"/> found and did: the structures of
/// the scheme its Props class does not declare, with the number of stored values of each.
/// </summary>
public sealed record RedbDropReport(
    string SchemeName,
    long SchemeId,
    int ClassVersion,
    int StoredVersion,
    bool DryRun,
    IReadOnlyList<RedbDropReportItem> Items)
{
    /// <summary>One line for a log: the scheme, both versions and what was (or would be) deleted.</summary>
    public override string ToString() =>
        $"Scheme '{SchemeName}' (id {SchemeId}), class version {ClassVersion}, database version {StoredVersion}: " +
        (Items.Count == 0
            ? "no structure the class does not declare."
            : (DryRun ? "would delete " : "deleted ") + string.Join(", ", Items.Select(i => $"{i.Path} ({i.Values} values)")) + ".");
}

/// <summary>A structure the class does not declare: its path in the scheme, its id and its stored values.</summary>
public sealed record RedbDropReportItem(string Path, long StructureId, long Values, bool Deleted);
