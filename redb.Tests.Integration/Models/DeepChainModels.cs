using redb.Core.Attributes;

namespace redb.Tests.Integration.Models;

/// <summary>An element of <see cref="DeepChainProps.Marks"/>, for GroupByArray over a deep tree.</summary>
public class DeepChainMark
{
    public string Kind { get; set; } = string.Empty;
}

/// <summary>A node of a chain deeper than 100 levels (MsSqlProDeepTreeTests), on a scheme of its own.</summary>
[RedbScheme("TestDeepChain")]
public class DeepChainProps
{
    public string Tag { get; set; } = string.Empty;
    public int Index { get; set; }
    public string Bucket { get; set; } = string.Empty;
    public DeepChainMark[]? Marks { get; set; }
}
