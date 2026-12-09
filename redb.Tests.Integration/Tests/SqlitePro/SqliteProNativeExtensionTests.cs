using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using redb.Core;
using redb.Core.Models.Entities;
using redb.Core.Pro.Extensions;
using redb.SQLite.Data;
using redb.SQLite.Pro.Extensions;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.SqlitePro;

/// <summary>
/// The JSON of an object (<c>LoadJsonAsync</c>, and the load of a linked object whose scheme has no class in the
/// process) is read by the function <c>get_object_json</c> of the native extension, on Pro too. The open registration
/// finds the extension shipped with the package; the Pro registration did not, so a consumer who sets no path got
/// "no such function: get_object_json". Every other test sets the path itself; this one starts without it.
/// </summary>
public class SqliteProNativeExtensionTests
{
    private const string Cs = "Data Source=redb_tests_native_extension_pro.db";

    [Fact]
    public async Task ProRegistrationWithoutAPath_LoadsTheExtension_AndReadsObjectJson()
    {
        // Test collections run one after another (xunit.runner.json), so the process-wide path can be taken away here
        // and put back after.
        var previous = SqliteDataSource.NativeExtensionPath;
        SqliteDataSource.NativeExtensionPath = null;
        try
        {
            Fixtures.SqliteTestSupport.DeleteDbFiles(Cs);
            var services = new ServiceCollection();
            services.AddLogging(b => b.SetMinimumLevel(LogLevel.Warning));
            services.AddRedbPro(options => options.UseSqlite(Cs));
            await using var provider = services.BuildServiceProvider();
            var redb = provider.GetRequiredService<IRedbService>();
            await redb.InitializeAsync(ensureCreated: true);
            await redb.SyncSchemeAsync<SimpleProps>();
            var id = await redb.SaveAsync(new RedbObject<SimpleProps> { name = "json", Props = new SimpleProps { Title = "t" } });

            var json = await redb.LoadJsonAsync(id);

            json.Should().NotBeNullOrEmpty().And.Contain("\"t\"");
        }
        finally
        {
            SqliteDataSource.NativeExtensionPath = previous;
        }
    }
}
