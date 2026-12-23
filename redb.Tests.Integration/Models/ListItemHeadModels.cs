using redb.Core.Attributes;
using redb.Core.Models.Entities;

namespace redb.Tests.Integration.Models;

/// <summary>A list of list items whose content is its unique key.</summary>
[RedbScheme("ListItemHeadUnique")]
public class ListItemHeadUniqueProps
{
    [RedbUnique]
    public List<RedbListItem>? Roles { get; set; }
}

/// <summary>A list of list items next to a scalar, for the save of a changed list.</summary>
[RedbScheme("ListItemHeadPlain")]
public class ListItemHeadPlainProps
{
    public string? Name { get; set; }
    public List<RedbListItem>? Roles { get; set; }
}
