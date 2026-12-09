using redb.Core.Attributes;

namespace redb.Tests.Integration.Models;

/// <summary>One long text and one large byte array: what redb.Export reads as a stream.</summary>
[RedbScheme("ExportLargeValue")]
public class ExportLargeValueProps
{
    public string? Text { get; set; }
    public byte[]? Blob { get; set; }
}
