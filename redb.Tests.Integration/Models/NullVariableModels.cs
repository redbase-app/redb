using System;
using redb.Core.Attributes;

namespace redb.Tests.Integration.Models;

/// <summary>Nullable fields an ordering comparison with an empty variable is checked on.</summary>
[RedbScheme("NullVariableProps")]
public class NullVariableProps
{
    public string Tag { get; set; } = "";
    public int? Age { get; set; }
    public DateTime? When { get; set; }
    public decimal? Amount { get; set; }
}
