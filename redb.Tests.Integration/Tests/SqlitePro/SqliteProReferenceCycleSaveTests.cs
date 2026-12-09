using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using redb.Core;
using redb.Core.Attributes;
using redb.Core.Models.Entities;
using redb.Core.Pro.Extensions;
using redb.SQLite.Pro.Extensions;

namespace redb.Tests.Integration.Tests.SqlitePro;

public class ReferenceCycleNode
{
    public string? Name { get; set; }
    public ReferenceCycleNode? Next { get; set; }
}

[RedbScheme("Save: reference cycle probe", Name = "reference_cycle_probe")]
public class ReferenceCycleProps
{
    public string? Title { get; set; }
    public ReferenceCycleNode? Head { get; set; }
}

/// <summary>
/// A Props graph with a back-reference through plain class properties: the save refuses it with an error naming the
/// cycle and writes nothing, instead of overflowing the stack in the object hash and killing the process.
/// </summary>
public class SqliteProReferenceCycleSaveTests
{
    private const string Cs = "Data Source=redb_tests_reference_cycle_pro.db";

    [Fact]
    public async Task SaveOfAGraphWithABackReference_IsRefusedAndWritesNothing()
    {
        Fixtures.SqliteTestSupport.DeleteDbFiles(Cs);
        var services = new ServiceCollection();
        services.AddLogging(b => b.SetMinimumLevel(LogLevel.Warning));
        services.AddRedbPro(options => options.UseSqlite(Cs));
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
