using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using redb.Core;
using redb.Core.Data;
using redb.Core.Models;
using redb.Core.Models.Configuration;
using redb.Tests.Integration.Fixtures;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// The index check and its repair on a database of its own: a dropped base index is reported Missing with what it serves,
/// the start-up logs one Warning and builds nothing, the repair builds it again; an index of a base name defined otherwise
/// is reported Differs and left as it is.
/// </summary>
public abstract class IndexRepairTestsBase
{
    protected abstract Task<string> CreateDatabaseAsync(string name);
    protected abstract Task DropDatabaseAsync(string name);
    protected abstract void AddRedb(IServiceCollection services, string connectionString, Action<RedbServiceConfiguration> configure);

    /// <summary>Drops the named index of the table.</summary>
    protected abstract string DropIndexSql(string table, string index);

    /// <summary>Creates an index of the given name over another column of <c>_objects</c>.</summary>
    protected abstract string CreateOtherIndexSql(string index);

    private const string Dropped = "IX__values__array_key";
    private const string Redefined = "IX__objects__name";

    [Fact]
    public async Task DroppedIndex_IsReported_NotBuiltAtStart_AndRepaired()
    {
        var name = $"redb_idxfix_{Guid.NewGuid():N}"[..24];
        var connectionString = await CreateDatabaseAsync(name);
        try
        {
            await using (var sp = Build(connectionString, null))
            {
                var redb = sp.GetRequiredService<IRedbService>();
                await redb.InitializeAsync(ensureCreated: true);
                var context = sp.GetRequiredService<IRedbContext>();
                await context.ExecuteAsync(DropIndexSql("_values", Dropped));
                await context.ExecuteAsync(DropIndexSql("_objects", Redefined));
                await context.ExecuteAsync(CreateOtherIndexSql(Redefined));
            }

            var logs = new CapturingLoggerProvider();
            await using (var sp = Build(connectionString, logs))
            {
                var redb = sp.GetRequiredService<IRedbService>();
                await redb.InitializeAsync();

                logs.Warnings.Should().ContainSingle(w => w.Contains(Dropped) && w.Contains(Redefined),
                    "the start names every index that differs in one Warning");

                var report = await redb.CheckBaseIndexesAsync();
                var missing = report.Findings.Single(f => f.Name == Dropped);
                missing.State.Should().Be(RedbIndexState.Missing, "the start builds nothing");
                missing.Expected.Origin.Should().Be(RedbIndexOrigin.Base);
                missing.Serves.Should().Contain("dictionary key", "the finding says what the index serves");
                report.Findings.Single(f => f.Name == Redefined).State.Should().Be(RedbIndexState.Differs);

                var result = await redb.RepairBaseIndexesAsync(allowOffline: true);
                result.Built.Should().Equal([Dropped], "the repair builds the missing index and nothing else");
                result.NotBuilt.Select(f => f.Name).Should().Equal([Redefined], "an index defined otherwise is never touched");

                var after = await redb.CheckBaseIndexesAsync();
                after.Findings.Select(f => f.Name).Should().Equal([Redefined]);
            }
        }
        finally
        {
            await DropDatabaseAsync(name);
        }
    }

    private ServiceProvider Build(string connectionString, CapturingLoggerProvider? logs)
    {
        var services = new ServiceCollection();
        services.AddLogging(b =>
        {
            b.SetMinimumLevel(LogLevel.Warning);
            if (logs != null) b.AddProvider(logs);
        });
        AddRedb(services, connectionString, c => c.EnablePropsCache = false);
        return services.BuildServiceProvider();
    }
}
