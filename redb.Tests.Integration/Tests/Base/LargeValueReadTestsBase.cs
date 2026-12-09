using redb.Core;
using redb.Core.Models.Contracts;
using redb.Core.Models.Entities;
using redb.Core.Query.Aggregation;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// Large values read asynchronously come back whole: a byte array of 10 MB and a text of 10 million characters through
/// LoadAsync and through a query, and a grouping whose result is one JSON value of more than a megabyte. On SQL Server
/// the async reads run with SequentialAccess and read the columns synchronously after ReadAsync; these tests hold the round trip and
/// the SequentialAccess rules (columns in ascending order, each read once) on every reader the paths use. No timing
/// assertion: the time is a measurement, not a gate.
/// </summary>
public abstract class LargeValueReadTestsBase
{
    private const int BlobSize = 10 * 1024 * 1024;
    private const int TextLength = 10 * 1024 * 1024;

    protected readonly IRedbService Redb;

    protected LargeValueReadTestsBase(IRedbService redb) => Redb = redb;

    private static byte[] Bytes(int seed)
    {
        var bytes = new byte[BlobSize];
        new Random(seed).NextBytes(bytes);
        return bytes;
    }

    private static string Text(int seed)
    {
        var random = new Random(seed);
        var chars = new char[TextLength];
        for (var i = 0; i < chars.Length; i++)
            chars[i] = (char)('a' + random.Next(26));
        // A character outside Latin-1 at both ends, so a text read as bytes of the wrong width does not match.
        chars[0] = 'Ж';
        chars[^1] = 'я';
        return new string(chars);
    }

    private void ClearPropsCache() => ((RedbServiceBase)Redb).PropsCache.Instance?.Clear();

    private async Task<(long Id, string Tag, byte[] Blob, string Text)> SeedLargeAsync(int seed)
    {
        await Redb.SyncSchemeAsync<LargeValueReadProps>();
        var tag = "lv-" + Guid.NewGuid().ToString("N")[..8];
        var blob = Bytes(seed);
        var text = Text(seed);
        var id = await Redb.SaveAsync(new RedbObject<LargeValueReadProps>
        {
            name = tag,
            Props = new LargeValueReadProps { Tag = tag, Blob = blob, Text = text }
        });
        ClearPropsCache();
        return (id, tag, blob, text);
    }

    private static void ShouldMatch(LargeValueReadProps? props, byte[] blob, string text)
    {
        props.Should().NotBeNull();
        props!.Blob.Should().NotBeNull();
        props.Blob!.Length.Should().Be(blob.Length);
        props.Blob.AsSpan().SequenceEqual(blob).Should().BeTrue("the byte array comes back byte for byte");
        props.Text.Should().NotBeNull();
        props.Text!.Length.Should().Be(text.Length);
        string.Equals(props.Text, text, StringComparison.Ordinal).Should().BeTrue("the text comes back character for character");
    }

    [Fact]
    public async Task LoadAsync_TenMegabyteBytesAndText_ComeBackWhole()
    {
        var (id, _, blob, text) = await SeedLargeAsync(17);

        var loaded = await Redb.LoadAsync<LargeValueReadProps>(id);

        loaded.Should().NotBeNull();
        ShouldMatch(loaded!.Props, blob, text);
    }

    [Fact]
    public async Task Query_TenMegabyteBytesAndText_ComeBackWhole()
    {
        var (id, tag, blob, text) = await SeedLargeAsync(29);

        var rows = await Redb.Query<LargeValueReadProps>().Where(p => p.Tag == tag).ToListAsync();

        rows.Should().ContainSingle().Which.id.Should().Be(id);
        ShouldMatch(rows[0].Props, blob, text);
    }

    [Fact]
    public async Task GroupBy_ResultOverOneMegabyte_ComesBackWhole()
    {
        await Redb.SyncSchemeAsync<LargeValueReadProps>();
        var tag = "lg-" + Guid.NewGuid().ToString("N")[..8];
        const int count = 1500;
        var padding = new string('x', 700);
        var objects = Enumerable.Range(0, count)
            .Select(i => (IRedbObject)new RedbObject<LargeValueReadProps>
            {
                name = $"{tag}-{i}",
                Props = new LargeValueReadProps { Tag = tag, Code = $"{tag}-{i:D5}-{padding}" }
            })
            .ToList();
        await Redb.SaveAsync(objects);

        var groups = await Redb.Query<LargeValueReadProps>().Where(p => p.Tag == tag)
            .GroupBy(p => p.Code)
            .SelectAsync(g => new { Key = g.Key, Count = Agg.Count(g) });

        groups.Sum(g => g.Key!.Length).Should().BeGreaterThan(1_000_000, "the grouping result is more than a megabyte of keys");
        groups.Should().HaveCount(count);
        groups.Should().OnlyContain(g => g.Count == 1);
        groups.Select(g => g.Key).Should().BeEquivalentTo(objects.Select(o => ((RedbObject<LargeValueReadProps>)o).Props!.Code));
    }
}
