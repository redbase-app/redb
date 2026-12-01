using redb.Core.Attributes;

namespace redb.Tests.Integration.Models;

// Props for the RedbScheme.RenamedFrom suite. The old class of a scenario carries no [RedbScheme], so its scheme is
// named after its FullName and the fixture does not sync it at start; the new class names it in RenamedFrom.

/// <summary>Older class of the plain rename.</summary>
public class SchemeRenameV1
{
    public string Title { get; set; } = "";
}

/// <summary>Next version: another class, another scheme name, the same stored scheme.</summary>
[RedbScheme(Name = "rename_scheme_v2", RenamedFrom = ["redb.Tests.Integration.Models.SchemeRenameV1"])]
public class SchemeRenameV2
{
    public string Title { get; set; } = "";
}

/// <summary>Older class of the both-stored case.</summary>
public class SchemeRenameBothV1
{
    public string Title { get; set; } = "";
}

[RedbScheme(Name = "rename_scheme_both", RenamedFrom = ["redb.Tests.Integration.Models.SchemeRenameBothV1"])]
public class SchemeRenameBothV2
{
    public string Title { get; set; } = "";
}

/// <summary>A chain of explicit names; the stored names are staged by SQL.</summary>
[RedbScheme(Name = "rename_scheme_chain", RenamedFrom = ["rename_scheme_chain_a", "rename_scheme_chain_b"])]
public class SchemeRenameChainProps
{
    public string Title { get; set; } = "";
}

/// <summary>A class whose scheme a version this process does not have renamed away (staged by SQL).</summary>
public class SchemeRenameGuardV1
{
    public string Title { get; set; } = "";
}

/// <summary>A class taking a scheme name that a scheme of this application was renamed from (staged by SQL).</summary>
public class SchemeRenameReuseProps
{
    public string Title { get; set; } = "";
}

/// <summary>The FullName-to-explicit-name rename that predates RenamedFrom: it records the history too.</summary>
[RedbScheme(Name = "rename_scheme_legacy")]
public class SchemeRenameLegacyProps
{
    public string Title { get; set; } = "";
}
