using redb.Core.Attributes;

namespace redb.Tests.Integration.Models;

// Props class of the stale structure tree suite (StaleStructureTreeTestsBase). The tests change the scheme behind the
// process's back, as another node would, and then save with this class.

/// <summary>A field the other node renames, one it drops, one whose type it changes.</summary>
[RedbScheme("Stale structure tree", Name = "stale_structure_tree")]
public class StaleStructureTreeProps
{
    public string Tag { get; set; } = "";
    public string? Note { get; set; }
    public string? Gone { get; set; }
    public long Level { get; set; }
}
