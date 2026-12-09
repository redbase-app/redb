using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using redb.Core;
using redb.Core.Models.Entities;
using redb.Core.Pro.Extensions;
using redb.SQLite.Pro.Extensions;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.SqlitePro;

/// <summary>
/// The props cache serves an entry while its hash equals the stored one, and the hash covers the object header. Two
/// nodes (two cache domains on one database): node B changes the header so that the joined header canon stays the same
/// string ('|' inside a name); node A must not keep serving the old header from its cache.
/// </summary>
public class SqliteProHashCanonHeaderCacheTests
{
    private const string Cs = "Data Source=redb_tests_hashcanon_header_pro.db";

    private static ServiceProvider Build(string domain)
    {
        var services = new ServiceCollection();
        services.AddLogging(b => b.SetMinimumLevel(LogLevel.Warning));
        services.AddRedbPro(options =>
        {
            options.UseSqlite(Cs);
            options.Configure(c =>
            {
                c.EnablePropsCache = true;
                c.SkipHashValidationOnCacheCheck = false;
                c.CacheDomain = $"hash-canon-header-{domain}";
            });
        });
        return services.BuildServiceProvider();
    }

    [Fact]
    public async Task HeaderChangeWithTheSameJoinedCanon_IsSeenByAnotherNode()
    {
        Fixtures.SqliteTestSupport.DeleteDbFiles(Cs);
        await using var nodeA = Build("a");
        await using var nodeB = Build("b");
        var a = nodeA.GetRequiredService<IRedbService>();
        var b = nodeB.GetRequiredService<IRedbService>();
        await a.InitializeAsync(ensureCreated: true);
        await b.InitializeAsync();
        await a.SyncSchemeAsync<SimpleProps>();
        await b.SyncSchemeAsync<SimpleProps>();

        var id = await a.SaveAsync(new RedbObject<SimpleProps> { name = "x|y", note = "", Props = new SimpleProps { Title = "p" } });
        (await a.LoadAsync<SimpleProps>(id))!.name.Should().Be("x|y", "precondition: node A has the object in its cache");

        var onB = (await b.LoadAsync<SimpleProps>(id))!;
        onB.name = "x";
        onB.note = "y|";
        await b.SaveAsync(onB);

        var onA = (await a.LoadAsync<SimpleProps>(id))!;
        onA.name.Should().Be("x");
        onA.note.Should().Be("y|");
    }
}
