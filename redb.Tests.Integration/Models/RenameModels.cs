using redb.Core.Attributes;

namespace redb.Tests.Integration.Models;

// Props for the [RedbRename] suite. Each scenario is a pair (or a chain) of classes for one scheme: the "V1" class is
// the class of an older application version, with no explicit scheme name, so its scheme is named after its FullName;
// the later classes pin that FullName as their explicit name. That is how a rename is deployed in the field (the class
// changes, the scheme stays), and it keeps the library's guard against two classes claiming one explicit name out of
// the way: only one class of each scheme declares the name.

/// <summary>Older class: a root field and a nested field that the next version renames.</summary>
public class RenameBasicV1
{
    public string Title { get; set; } = "";
    public long Count { get; set; }
    public RenameAddressV1 Address { get; set; } = new();
}

public class RenameAddressV1
{
    public string City { get; set; } = "";
    public string Street { get; set; } = "";
}

/// <summary>Next version: Title is Heading, Address.City is Address.Town.</summary>
[RedbScheme(Name = "redb.Tests.Integration.Models.RenameBasicV1")]
public class RenameBasicV2
{
    [RedbRename("Title")]
    public string Heading { get; set; } = "";
    public long Count { get; set; }
    public RenameAddressV2 Address { get; set; } = new();
}

public class RenameAddressV2
{
    [RedbRename("City")]
    public string Town { get; set; } = "";
    public string Street { get; set; } = "";
}

/// <summary>Chain: Title, then Heading (staged by SQL: a second class claiming the explicit name would be a name
/// conflict), then Caption.</summary>
public class RenameChainV1
{
    public string Title { get; set; } = "";
}

[RedbScheme(Name = "redb.Tests.Integration.Models.RenameChainV1")]
public class RenameChainV3
{
    [RedbRename("Title")]
    [RedbRename("Heading")]
    public string Caption { get; set; } = "";
}

/// <summary>Separate scheme for the direct jump V1 to V3 of the chain.</summary>
public class RenameJumpV1
{
    public string Title { get; set; } = "";
}

[RedbScheme(Name = "redb.Tests.Integration.Models.RenameJumpV1")]
public class RenameJumpV3
{
    [RedbRename("Title")]
    [RedbRename("Heading")]
    public string Caption { get; set; } = "";
}

/// <summary>The database stores both the previous name and the new one.</summary>
public class RenameBothV1
{
    public string Title { get; set; } = "";
    public string Heading { get; set; } = "";
}

[RedbScheme(Name = "redb.Tests.Integration.Models.RenameBothV1")]
public class RenameBothV2
{
    [RedbRename("Title")]
    public string Heading { get; set; } = "";
}

/// <summary>A previous name that another property of the same class carries again: read once the rename is applied.</summary>
public class RenameClashProps
{
    [RedbRename("Title")]
    public string Heading { get; set; } = "";
    public string Title { get; set; } = "";
}

/// <summary>A name freed by a rename (Title to Heading, staged by SQL) is taken again by a new property.</summary>
public class RenameReuseV1
{
    public string Title { get; set; } = "";
}

[RedbScheme(Name = "redb.Tests.Integration.Models.RenameReuseV1")]
public class RenameReuseV3
{
    [RedbRename("Title")]
    public string Heading { get; set; } = "";
    public string Title { get; set; } = "";
}

/// <summary>Rename and type change at once: int Count becomes long Total (both live in _Long).</summary>
public class RenameTypeV1
{
    public int Count { get; set; }
}

[RedbScheme(Name = "redb.Tests.Integration.Models.RenameTypeV1")]
public class RenameTypeV2
{
    [RedbRename("Count")]
    public long Total { get; set; }
}

/// <summary>A rename that moves the property across another in name order: Title sorts after Alpha, Aaron before.</summary>
public class RenameHashV1
{
    public string Alpha { get; set; } = "";
    public string Title { get; set; } = "";
    public string Zulu { get; set; } = "";
}

[RedbScheme(Name = "redb.Tests.Integration.Models.RenameHashV1")]
public class RenameHashV2
{
    [RedbRename("Title")]
    public string Aaron { get; set; } = "";
    public string Alpha { get; set; } = "";
    public string Zulu { get; set; } = "";
}

/// <summary>Two properties that swap names through a temporary name: Left to Tmp, Right to Left, Tmp to Right (the first two
/// deployments are staged by SQL).</summary>
public class RenameSwapV1
{
    public string Left { get; set; } = "";
    public string Right { get; set; } = "";
}

[RedbScheme(Name = "redb.Tests.Integration.Models.RenameSwapV1")]
public class RenameSwapV3
{
    [RedbRename("Left")]
    [RedbRename("Tmp")]
    public string Right { get; set; } = "";
    [RedbRename("Right")]
    public string Left { get; set; } = "";
}

/// <summary>A swap in one step: refused from the class alone (no [RedbScheme], so the fixture does not sync it).</summary>
public class RenameSwapOneStep
{
    [RedbRename("Left")]
    public string Right { get; set; } = "";
    [RedbRename("Right")]
    public string Left { get; set; } = "";
}
