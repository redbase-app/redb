using redb.Core.Attributes;

namespace redb.Tests.Integration.Models;

// A newer and an older build of one Props class, for the older-model suite (OlderModelTestsBase). Two classes cannot
// share one scheme name in a process (ClrSchemeTypeIndex), so the newer class syncs and saves under its own name and
// the test renames that scheme to the older class's name: the older class then meets exactly the structures and values
// the newer build left.

/// <summary>The newer build: adds Extra.</summary>
[RedbScheme("Older model: new field, newer build", Name = "older_model_field_newer")]
public class OlderModelFieldNewerProps
{
    public string Tag { get; set; } = "";
    public string? Extra { get; set; }
}

/// <summary>The older build: no Extra.</summary>
[RedbScheme("Older model: new field, older build", Name = "older_model_field")]
public class OlderModelFieldOlderProps
{
    public string Tag { get; set; } = "";
}

/// <summary>The newer build: Level is a long.</summary>
[RedbScheme("Older model: type change, newer build", Name = "older_model_type_newer")]
public class OlderModelTypeNewerProps
{
    public string Tag { get; set; } = "";
    public long Level { get; set; }
}

/// <summary>The older build: Level was a bool.</summary>
[RedbScheme("Older model: type change, older build", Name = "older_model_type")]
public class OlderModelTypeOlderProps
{
    public string Tag { get; set; } = "";
    public bool Level { get; set; }
}

/// <summary>The newer build: adds Country to the nested class and Note to the list element.</summary>
[RedbScheme("Older model: nested fields, newer build", Name = "older_model_nested_newer")]
public class OlderModelNestedNewerProps
{
    public string Tag { get; set; } = "";
    public OlderModelPlaceNewer? Place { get; set; }
    public List<OlderModelLineNewer>? Lines { get; set; }
}

public class OlderModelPlaceNewer
{
    public string City { get; set; } = "";
    public string? Country { get; set; }
}

public class OlderModelLineNewer
{
    public string Name { get; set; } = "";
    public string? Note { get; set; }
}

/// <summary>The older build: no Country, no Note.</summary>
[RedbScheme("Older model: nested fields, older build", Name = "older_model_nested")]
public class OlderModelNestedOlderProps
{
    public string Tag { get; set; } = "";
    public OlderModelPlaceOlder? Place { get; set; }
    public List<OlderModelLineOlder>? Lines { get; set; }
}

public class OlderModelPlaceOlder
{
    public string City { get; set; } = "";
}

public class OlderModelLineOlder
{
    public string Name { get; set; } = "";
}
