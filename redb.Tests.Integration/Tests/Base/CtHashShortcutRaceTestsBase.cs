using Microsoft.Extensions.DependencyInjection;
using redb.Core;
using redb.Core.Interception;
using redb.Core.Models.Entities;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// The ChangeTracking hash shortcut skips the values of an object whose hash equals the stored one. The stored hashes
/// are read before the transaction; another save of the same object can commit between that read and the object lock.
/// The shortcut must then not hold: the save writes its own state and the stored hash matches the stored content.
/// The other save runs from a <see cref="IRedbSaveInterceptor.SavingAsync"/> of the first one: Saving comes after the
/// hash read and before the lock.
/// </summary>
public abstract class CtHashShortcutRaceTestsBase
{
    private readonly IServiceProvider _services;

    protected CtHashShortcutRaceTestsBase(IServiceProvider services) => _services = services;

    [Fact]
    public async Task UnchangedSave_AfterAnotherSaveCommittedBeforeTheLock_WritesItsStateUnderAMatchingHash()
    {
        using var scopeA = _services.CreateScope();
        var a = scopeA.ServiceProvider.GetRequiredService<IRedbService>();
        await a.SyncSchemeAsync<CtProbeProps>();
        var id = await a.SaveAsync(new RedbObject<CtProbeProps> { name = "ct-race", Props = new CtProbeProps { Label = "first" } });
        try
        {
            var objA = (await a.LoadAsync<CtProbeProps>(id))!;

            var registry = _services.GetRequiredService<IRedbSaveInterceptorRegistry>();
            var fired = 0;
            using (registry.Add(new OnSaving(async ctx =>
            {
                if (!ctx.RootObjects.Any(o => o.Id == id) || Interlocked.Exchange(ref fired, 1) == 1)
                    return;
                using var scopeB = _services.CreateScope();
                var b = scopeB.ServiceProvider.GetRequiredService<IRedbService>();
                var objB = (await b.LoadAsync<CtProbeProps>(id))!;
                objB.Props.Label = "second";
                await b.SaveAsync(objB);
            })))
            {
                await a.SaveAsync(objA);
            }

            fired.Should().Be(1, "the other save ran inside the first one");

            using var scopeC = _services.CreateScope();
            var c = scopeC.ServiceProvider.GetRequiredService<IRedbService>();
            var stored = (await c.LoadAsync<CtProbeProps>(id))!;
            stored.Props.Label.Should().Be("first", "the save that locked last writes its own state");
            stored.hash.Should().Be(stored.ComputeHash(), "the stored hash describes the stored content");
        }
        finally
        {
            await a.Context.ExecuteAsync($"DELETE FROM _objects WHERE _id = {id}");
        }
    }

    private sealed class OnSaving(Func<RedbSavingContext, Task> act) : IRedbSaveInterceptor
    {
        public Task SavingAsync(RedbSavingContext context, CancellationToken cancellationToken = default) => act(context);
    }
}
