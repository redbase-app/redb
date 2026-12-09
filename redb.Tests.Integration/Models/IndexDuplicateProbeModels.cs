using redb.Core.Attributes;

namespace redb.Tests.Integration.Models;

/// <summary>
/// A scheme only IndexRepairTestsBase.DuplicateRows_KeepTheIndexUnbuilt_AreListed_AndNothingIsDeleted saves into: one text
/// field, stored as one root row whose copy the test writes by SQL.
/// </summary>
[RedbScheme("index_duplicate_probe")]
public class IndexDuplicateProbeProps
{
    public string Name { get; set; } = string.Empty;
}
