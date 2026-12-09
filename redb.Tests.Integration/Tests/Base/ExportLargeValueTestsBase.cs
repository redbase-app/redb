using Microsoft.Extensions.DependencyInjection;
using redb.Core;
using redb.Core.Data;
using redb.Core.Models.Entities;
using redb.Export.Flat;
using redb.Export.Providers;
using redb.Export.Services;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// redb.Export reads a long text and a large byte array as streams, on a reader opened with SequentialAccess: on SQL
/// Server a default reader buffered the whole row, and a 10 MB value took seconds, a 50 MB one most of a minute. These
/// tests carry a 10 MB byte array and a 10 M-character text, in the props and in the object header, through an export
/// and an import, and through the flat export. They check the values, not the time.
/// Every test runs on scratch databases of its own; the subclass creates and drops them.
/// </summary>
public abstract class ExportLargeValueTestsBase
{
    private const int Size = 10 * 1024 * 1024;
    private const int TextLength = 10_000_000;

    private static readonly string LongText = BuildText();
    private static readonly byte[] LargeBytes = BuildBytes();

    /// <summary>The provider name of <see cref="ProviderFactory"/>: postgres, mssql or sqlite.</summary>
    protected abstract string ProviderName { get; }

    /// <summary>A new empty database of this run; the subclass drops it afterwards.</summary>
    protected abstract Task<string> NewDatabaseAsync(string suffix);

    /// <summary>A redb service over <paramref name="cs"/> with a cache domain of its own.</summary>
    protected abstract ServiceProvider Build(string cs);

    /// <summary>The first column of the first row as text, null for SQL NULL or no row.</summary>
    protected abstract Task<string?> ScalarAsync(string cs, string sql);

    /// <summary>A file the subclass deletes afterwards.</summary>
    protected abstract string NewFile();

    /// <summary>What a source database needs before the flat export reads it (SQL Server: snapshot isolation allowed).</summary>
    protected abstract Task AllowFlatSourceAsync(string cs);

    /// <summary>A query for the name of the one table of the database that has the column <paramref name="column"/>.</summary>
    protected abstract string TableWithColumnSql(string column);

    /// <summary>A query for the number of characters of a text column of the single row of a table.</summary>
    protected abstract string TextLengthSql(string table, string column);

    /// <summary>A query for the number of bytes of a binary column of the single row of a table.</summary>
    protected abstract string BytesLengthSql(string table, string column);

    [Fact]
    public async Task ARoundTrip_CarriesATenMegabyteByteArrayAndATenMillionCharacterText()
    {
        var (source, id) = await SourceAsync();

        var file = NewFile();
        await using (var provider = ProviderFactory.Create(ProviderName))
        {
            await provider.OpenAsync(source);
            await new ExportService(provider, verbose: false, batchSize: 1000).ExportAsync(file, null, compress: false, dryRun: false);
        }

        var target = await NewEmptyAsync("dst");
        await using (var provider = ProviderFactory.Create(ProviderName))
        {
            await provider.OpenAsync(target);
            await new ImportService(provider, verbose: false, batchSize: 1000).ImportAsync(file, clean: true, dryRun: false);
        }

        // The service that created the empty target took a block of ids before the import reset the sequence.
        RedbKeyGeneratorBase.ClearAllCaches();

        await using var services = Build(target);
        var redb = services.GetRequiredService<IRedbService>();
        await InitializeAsync(redb);
        var loaded = await redb.LoadAsync<ExportLargeValueProps>(id);

        loaded.Should().NotBeNull();
        loaded!.Props.Text.Should().HaveLength(TextLength);
        (loaded.Props.Text == LongText).Should().BeTrue("the props text comes back whole");
        loaded.Props.Blob.Should().NotBeNull();
        loaded.Props.Blob!.AsSpan().SequenceEqual(LargeBytes).Should().BeTrue("the props bytes come back whole");
        (loaded.note == LongText).Should().BeTrue("the header note comes back whole");
        loaded.value_bytes.Should().NotBeNull();
        loaded.value_bytes!.AsSpan().SequenceEqual(LargeBytes).Should().BeTrue("the header bytes come back whole");
    }

    [Fact]
    public async Task AFlatExport_WritesATenMegabyteByteArrayAndATenMillionCharacterText()
    {
        var (source, _) = await SourceAsync();
        await AllowFlatSourceAsync(source);
        var flat = await NewDatabaseAsync("flat");

        await using (var from = ProviderFactory.Create(ProviderName))
        await using (var to = ProviderFactory.Create(ProviderName))
        {
            await from.OpenAsync(source);
            await to.OpenAsync(flat);
            await new FlatExportService(from, to, verbose: false, batchSize: 100).ExportAsync([typeof(ExportLargeValueProps)]);
        }

        var table = await ScalarAsync(flat, TableWithColumnSql("Blob"));
        table.Should().NotBeNull("the flat export writes the scheme's table");
        (await ScalarAsync(flat, TextLengthSql(table!, "Text"))).Should().Be(TextLength.ToString());
        (await ScalarAsync(flat, BytesLengthSql(table!, "Blob"))).Should().Be(Size.ToString());
        (await ScalarAsync(flat, TextLengthSql(FlatNaming.ObjectsTable, "_note"))).Should().Be(TextLength.ToString());
        (await ScalarAsync(flat, BytesLengthSql(FlatNaming.ObjectsTable, "_value_bytes"))).Should().Be(Size.ToString());
    }

    /// <summary>A database with one object: the large values in its props and in its header.</summary>
    private async Task<(string Cs, long Id)> SourceAsync()
    {
        var source = await NewEmptyAsync("src");
        await using var services = Build(source);
        var redb = services.GetRequiredService<IRedbService>();
        await InitializeAsync(redb);
        await redb.SyncSchemeAsync<ExportLargeValueProps>();
        var id = await redb.SaveAsync(new RedbObject<ExportLargeValueProps>
        {
            name = "large",
            note = LongText,
            value_bytes = LargeBytes,
            Props = new ExportLargeValueProps { Text = LongText, Blob = LargeBytes },
        });
        return (source, id);
    }

    private async Task<string> NewEmptyAsync(string suffix)
    {
        var cs = await NewDatabaseAsync(suffix);
        await using var services = Build(cs);
        await services.GetRequiredService<IRedbService>().InitializeAsync(ensureCreated: true, typeof(ExportService).Assembly);
        return cs;
    }

    /// <summary>Start-up without the scheme scan of the test assembly.</summary>
    private static Task InitializeAsync(IRedbService redb) => redb.InitializeAsync(typeof(ExportService).Assembly);

    private static string BuildText() => string.Create(TextLength, 0, (span, _) =>
    {
        for (var i = 0; i < span.Length; i++)
            span[i] = (char)('a' + i % 26);
    });

    private static byte[] BuildBytes()
    {
        var bytes = new byte[Size];
        for (var i = 0; i < bytes.Length; i++)
            bytes[i] = (byte)(i % 251);
        return bytes;
    }
}
