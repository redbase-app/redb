using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using redb.Core;
using redb.Core.Models.Entities;
using redb.Core.Pro.Extensions;
using redb.SQLite.Pro.Extensions;

namespace redb.Tests.Integration.Tests.SqlitePro;

/// <summary>
/// With <c>AutoRecomputeHash = false</c> the save computes no object hash, so the walk that refuses a reference cycle
/// there does not run: the walk that builds the value rows meets the cycle first. It must refuse it too and write
/// nothing, not overflow the stack.
/// </summary>
public class SqliteProReferenceCycleNoHashTests
{
    private const string Cs = "Data Source=redb_tests_reference_cycle_nohash_pro.db";

    [Fact]
    public async Task SaveOfAGraphWithABackReference_WithoutHashRecompute_IsRefusedAndWritesNothing()
    {
        Fixtures.SqliteTestSupport.DeleteDbFiles(Cs);
        var services = new ServiceCollection();
        services.AddLogging(b => b.SetMinimumLevel(LogLevel.Warning));
        services.AddRedbPro(options =>
        {
            options.UseSqlite(Cs);
            options.Configure(c => c.AutoRecomputeHash = false);
        });
        await using var provider = services.BuildServiceProvider();
        var redb = provider.GetRequiredService<IRedbService>();
        await redb.InitializeAsync(ensureCreated: true);
        await redb.SyncSchemeAsync<ReferenceCycleProps>();

        var first = new ReferenceCycleNode { Name = "first" };
        first.Next = new ReferenceCycleNode { Name = "second", Next = first };

        var act = () => redb.SaveAsync(new RedbObject<ReferenceCycleProps>
            { name = "cycle", Props = new ReferenceCycleProps { Title = "t", Head = first } });

        await act.Should().ThrowAsync<InvalidOperationException>()
            .WithMessage($"*reference cycle*{nameof(ReferenceCycleNode)}*");
        (await redb.Query<ReferenceCycleProps>().CountAsync()).Should().Be(0, "nothing of the refused save is written");
    }
}
