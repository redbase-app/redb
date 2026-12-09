using Microsoft.Extensions.DependencyInjection;
using redb.Core;
using redb.Core.Attributes;
using redb.Core.Models.Entities;
using redb.Tests.Integration.Fixtures;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>A class of the application put into object-typed places of the probe schemes.</summary>
public class ObjectPlacePayload
{
    public string Code { get; set; } = "";
    public int Qty { get; set; }
}

/// <summary>Object-typed places: a single field, a dictionary item, a list item.</summary>
public interface IObjectPlaceProps
{
    object? Any { get; set; }
    Dictionary<string, object>? Bag { get; set; }
    List<object>? Items { get; set; }
}

[RedbScheme(Name = "ObjectPlaceWarningFree")]
public class ObjectPlaceWarningFreeProps : IObjectPlaceProps
{
    public object? Any { get; set; }
    public Dictionary<string, object>? Bag { get; set; }
    public List<object>? Items { get; set; }
}

[RedbScheme(Name = "ObjectPlaceWarningPro")]
public class ObjectPlaceWarningProProps : IObjectPlaceProps
{
    public object? Any { get; set; }
    public Dictionary<string, object>? Bag { get; set; }
    public List<object>? Items { get; set; }
}

/// <summary>
/// A class instance saved into an object-typed place (single field, dictionary item, list item) loses its fields: 4.8
/// writes its ToString() text or an element row without a value. The save goes on as before and the log gets one
/// warning per field and process, naming the scheme, the field and the runtime type. Each test builds its own host and
/// database file, and each level uses its own scheme, so the per-process warning set does not leak between them.
/// </summary>
public abstract class ClassInObjectPlaceWarningTestsBase<TProps> where TProps : class, IObjectPlaceProps, new()
{
    protected abstract ServiceProvider Build(string dbFile, CapturingLoggerProvider capture);

    protected abstract string DbFile { get; }

    protected abstract string SchemeName { get; }

    private static TProps WithInstances(int n) => new()
    {
        Any = new ObjectPlacePayload { Code = "single-" + n, Qty = n },
        Bag = new Dictionary<string, object> { ["plain"] = 5, ["payload"] = new ObjectPlacePayload { Code = "dict-" + n, Qty = n } },
        Items = new List<object> { "text", new ObjectPlacePayload { Code = "list-" + n, Qty = n } }
    };

    [Fact]
    public async Task ClassInstancesInObjectPlaces_SaveSucceeds_AndEachFieldIsWarnedOnce()
    {
        var capture = new CapturingLoggerProvider();
        await using var sp = Build(DbFile, capture);
        await using var scope = sp.CreateAsyncScope();
        var redb = scope.ServiceProvider.GetRequiredService<IRedbService>();
        await redb.InitializeAsync(ensureCreated: true);
        await redb.SyncSchemeAsync<TProps>();

        for (var n = 1; n <= 3; n++)
        {
            var id = await redb.SaveAsync(new RedbObject<TProps> { name = "object-place-" + n, Props = WithInstances(n) });
            id.Should().BePositive("the save goes on as before");
        }

        var warnings = capture.Warnings.Where(w => w.Contains("object-typed place")).ToList();
        warnings.Should().HaveCount(3, "one warning per field (Any, Bag, Items), not one per save");
        foreach (var field in new[] { "'Any'", "'Bag'", "'Items'" })
            warnings.Should().ContainSingle(w => w.Contains(field) && w.Contains("'" + SchemeName + "'")
                && w.Contains(typeof(ObjectPlacePayload).FullName!));
        warnings.Single(w => w.Contains("'Items'")).Should().Contain("element row without a value");
        warnings.Single(w => w.Contains("'Any'")).Should().Contain("ToString()");
    }

    [Fact]
    public async Task PlainValuesInObjectPlaces_AreNotWarned()
    {
        var capture = new CapturingLoggerProvider();
        await using var sp = Build("plain_" + DbFile, capture);
        await using var scope = sp.CreateAsyncScope();
        var redb = scope.ServiceProvider.GetRequiredService<IRedbService>();
        await redb.InitializeAsync(ensureCreated: true);
        await redb.SyncSchemeAsync<TProps>();

        await redb.SaveAsync(new RedbObject<TProps>
        {
            name = "object-place-plain",
            Props = new TProps
            {
                Any = 42,
                Bag = new Dictionary<string, object> { ["n"] = 1.5m, ["u"] = new Uri("https://example.org/") },
                Items = new List<object> { "a", Guid.NewGuid() }
            }
        });

        capture.Warnings.Should().NotContain(w => w.Contains("object-typed place"));
    }
}
