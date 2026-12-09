using redb.Core.Attributes;

namespace redb.Tests.Integration.Models;

/// <summary>
/// An array of text read by a page in object order (MsSqlProContainsWalkTests): SQL Server Pro walks the array's rows
/// before the streams answer.
/// </summary>
[RedbScheme("TestContainsWalk")]
public class ContainsWalkProps
{
    public int Age { get; set; }
    public string? Department { get; set; }
    public string[]? Skills { get; set; }
}
