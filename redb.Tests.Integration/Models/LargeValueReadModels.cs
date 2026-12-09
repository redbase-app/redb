using redb.Core.Attributes;

namespace redb.Tests.Integration.Models;

/// <summary>Large values read back asynchronously: a byte array and a text of megabytes, a tag and a group code.</summary>
[RedbScheme("LargeValueRead")]
public class LargeValueReadProps
{
    public string Tag { get; set; } = "";
    public string? Code { get; set; }
    public byte[]? Blob { get; set; }
    public string? Text { get; set; }
}
