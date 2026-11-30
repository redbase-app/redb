using redb.Core;
using redb.Core.Models.Configuration;
using redb.Core.Models.Entities;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// REPRO (red expected before a guard): a process built with an OLDER Props class starts against a database a NEWER
/// build already synced and wrote, as in a rolling deployment. The newer class syncs and saves under its own scheme
/// name; the scheme is then renamed to the older class's name, so the older class meets the structures and values the
/// newer build left. Each test states the safe outcome: the older process does not take the newer build's data away.
/// </summary>
public abstract class OlderModelTestsBase : IAsyncLifetime
{
    protected readonly IRedbService Redb;

    protected OlderModelTestsBase(IRedbService redb) => Redb = redb;

    /// <summary>Pro saves with ChangeTracking as well; the free providers have DeleteInsert only.</summary>
    protected virtual bool HasChangeTracking => true;

    private static readonly string[] Schemes =
        ["older_model_field_newer", "older_model_field", "older_model_type_newer", "older_model_type",
         "older_model_nested_newer", "older_model_nested"];

    public async Task InitializeAsync()
    {
        foreach (var s in Schemes) await ResetAsync(s);
    }

    public async Task DisposeAsync()
    {
        foreach (var s in Schemes) await ResetAsync(s);
    }

    private async Task ResetAsync(string scheme)
    {
        await Redb.Context.ExecuteAsync($"DELETE FROM _objects WHERE _id_scheme IN (SELECT _id FROM _schemes WHERE _name = '{scheme}')");
        await Redb.Context.ExecuteAsync($"DELETE FROM _structures WHERE _id_scheme IN (SELECT _id FROM _schemes WHERE _name = '{scheme}')");
        await Redb.Context.ExecuteAsync($"DELETE FROM _schemes WHERE _name = '{scheme}'");
        Redb.Cache.Clear();
    }

    /// <summary>The newer build's scheme becomes the older build's: same structures, same values.</summary>
    private async Task HandOverAsync(string newer, string older)
    {
        await Redb.Context.ExecuteAsync($"UPDATE _schemes SET _name = '{older}' WHERE _name = '{newer}'");
        Redb.Cache.Clear();
    }

    private async Task<long?> StructureIdAsync(string scheme, string name) =>
        await Redb.Context.ExecuteScalarAsync<long?>(
            $"SELECT _id FROM _structures WHERE _name = '{name}' AND _id_scheme IN (SELECT _id FROM _schemes WHERE _name = '{scheme}')");

    private Task<long?> ValuesAsync(long structureId, string column) =>
        Redb.Context.ExecuteScalarAsync<long?>(
            $"SELECT CAST(COUNT(*) AS BIGINT) FROM _values WHERE _id_structure = {structureId} AND {column} IS NOT NULL");

    private async Task<(long Extra, List<long> Ids)> SeedNewFieldAsync()
    {
        await Redb.SyncSchemeAsync<OlderModelFieldNewerProps>();
        var ids = new List<long>();
        foreach (var i in new[] { 1, 2, 3 })
            ids.Add(await Redb.SaveAsync(new RedbObject<OlderModelFieldNewerProps>
                { name = $"om-{i}", Props = new OlderModelFieldNewerProps { Tag = $"t{i}", Extra = $"x{i}" } }));
        var extra = (await StructureIdAsync("older_model_field_newer", "Extra"))!.Value;
        (await ValuesAsync(extra, "_String")).Should().Be(3, "precondition: the newer build wrote Extra");
        await HandOverAsync("older_model_field_newer", "older_model_field");
        return (extra, ids);
    }

    [Fact(Skip = "Unit 2 of the older-model guard: the scheme version keeps a newer build's structures and types")]
    public async Task OlderProcessStart_DefaultSettings_KeepsTheNewerField()
    {
        var (extra, _) = await SeedNewFieldAsync();

        await Redb.SyncSchemeAsync<OlderModelFieldOlderProps>();

        (await StructureIdAsync("older_model_field", "Extra")).Should().Be(extra, "the structure of the newer field stays");
        (await ValuesAsync(extra, "_String")).Should().Be(3, "and so do its values in every object");
    }

    [Fact(Skip = "Unit 2 of the older-model guard: the scheme version keeps a newer build's structures and types")]
    public async Task OlderProcessStart_TypeChangedByTheNewerBuild_KeepsTheNewerType()
    {
        await Redb.SyncSchemeAsync<OlderModelTypeNewerProps>();
        foreach (var i in new[] { 1, 2, 3 })
            await Redb.SaveAsync(new RedbObject<OlderModelTypeNewerProps>
                { name = $"om-{i}", Props = new OlderModelTypeNewerProps { Tag = $"t{i}", Level = i % 2 } });
        var level = (await StructureIdAsync("older_model_type_newer", "Level"))!.Value;
        var newerType = await Redb.Context.ExecuteScalarAsync<long?>($"SELECT _id_type FROM _structures WHERE _id = {level}");
        await HandOverAsync("older_model_type_newer", "older_model_type");

        await Redb.SyncSchemeAsync<OlderModelTypeOlderProps>();

        (await Redb.Context.ExecuteScalarAsync<long?>($"SELECT _id_type FROM _structures WHERE _id = {level}"))
            .Should().Be(newerType, "the older build does not take the type back");
        (await ValuesAsync(level, "_Long")).Should().Be(3, "the values stay in the newer type's column");
    }

    [Theory]
    [InlineData(PropsSaveStrategy.DeleteInsert)]
    [InlineData(PropsSaveStrategy.ChangeTracking)]
    public async Task OlderProcessSave_KeepsTheNewerFieldOfTheObject(PropsSaveStrategy strategy)
    {
        if (strategy == PropsSaveStrategy.ChangeTracking && !HasChangeTracking) return;
        var (extra, ids) = await SeedNewFieldAsync();
        var strict = Redb.Configuration.DefaultStrictDeleteExtra;
        var saving = Redb.Configuration.PropsSaveStrategy;
        try
        {
            // The older process started without the destructive sync, so the structure is there; it then saves.
            Redb.Configuration.DefaultStrictDeleteExtra = false;
            Redb.Configuration.PropsSaveStrategy = strategy;
            await Redb.SyncSchemeAsync<OlderModelFieldOlderProps>();

            var obj = (await Redb.LoadAsync<OlderModelFieldOlderProps>(ids[0]))!;
            obj.Props.Tag = "edited";
            await Redb.SaveAsync(obj);
        }
        finally
        {
            Redb.Configuration.DefaultStrictDeleteExtra = strict;
            Redb.Configuration.PropsSaveStrategy = saving;
        }

        (await ValuesAsync(extra, "_String")).Should().Be(3, $"{strategy}: the saved object keeps its Extra value");
    }

    // ===== fields a newer build added inside a nested class and a list element =====

    private async Task<(long Country, long Note, long Id)> SeedNestedAsync()
    {
        await Redb.SyncSchemeAsync<OlderModelNestedNewerProps>();
        var id = await Redb.SaveAsync(new RedbObject<OlderModelNestedNewerProps>
        {
            name = "om-nested",
            Props = new OlderModelNestedNewerProps
            {
                Tag = "t",
                Place = new OlderModelPlaceNewer { City = "Berlin", Country = "DE" },
                Lines = [new OlderModelLineNewer { Name = "a", Note = "na" }, new OlderModelLineNewer { Name = "b", Note = "nb" }]
            }
        });
        var place = (await StructureIdAsync("older_model_nested_newer", "Place"))!.Value;
        var lines = (await StructureIdAsync("older_model_nested_newer", "Lines"))!.Value;
        var country = (await Redb.Context.ExecuteScalarAsync<long?>($"SELECT _id FROM _structures WHERE _name = 'Country' AND _id_parent = {place}"))!.Value;
        var note = (await Redb.Context.ExecuteScalarAsync<long?>($"SELECT _id FROM _structures WHERE _name = 'Note' AND _id_parent = {lines}"))!.Value;
        await HandOverAsync("older_model_nested_newer", "older_model_nested");
        return (country, note, id);
    }

    private async Task<T> WithStrategyAsync<T>(PropsSaveStrategy strategy, Func<Task<T>> act)
    {
        var strict = Redb.Configuration.DefaultStrictDeleteExtra;
        var saving = Redb.Configuration.PropsSaveStrategy;
        try
        {
            Redb.Configuration.DefaultStrictDeleteExtra = false;
            Redb.Configuration.PropsSaveStrategy = strategy;
            await Redb.SyncSchemeAsync<OlderModelNestedOlderProps>();
            return await act();
        }
        finally
        {
            Redb.Configuration.DefaultStrictDeleteExtra = strict;
            Redb.Configuration.PropsSaveStrategy = saving;
        }
    }

    [Theory]
    [InlineData(PropsSaveStrategy.DeleteInsert)]
    [InlineData(PropsSaveStrategy.ChangeTracking)]
    public async Task OlderProcessSave_TopLevelEdit_KeepsTheNewerNestedFields_OrRefuses(PropsSaveStrategy strategy)
    {
        if (strategy == PropsSaveStrategy.ChangeTracking && !HasChangeTracking) return;
        var (country, note, id) = await SeedNestedAsync();

        var error = await WithStrategyAsync(strategy, async () =>
        {
            var obj = (await Redb.LoadAsync<OlderModelNestedOlderProps>(id))!;
            obj.Props.Tag = "edited";
            try { await Redb.SaveAsync(obj); return (Exception?)null; }
            catch (Exception ex) { return ex; }
        });

        if (strategy == PropsSaveStrategy.DeleteInsert)
        {
            // DeleteInsert rewrites Place and Lines, which would take Country and Note: refused, nothing written.
            var older = error.Should().BeOfType<redb.Core.Exceptions.RedbPropsClassOlderException>().Subject;
            older.UnknownFields.Should().BeEquivalentTo(["Lines.Note", "Place.Country"]);
            older.SchemeName.Should().Be("older_model_nested");
            older.Message.Should().Contain("Upgrade this process").And.NotContain("DE").And.NotContain("na");
        }
        else
        {
            // ChangeTracking updates Tag alone and keeps the rows of Place and Lines: the save goes through.
            error.Should().BeNull();
        }
        (await ValuesAsync(country, "_String")).Should().Be(1, $"{strategy}: Country stays");
        (await ValuesAsync(note, "_String")).Should().Be(2, $"{strategy}: both Notes stay");
    }

    [Fact]
    public async Task OlderProcessSave_ChangeTracking_EditInsideTheNestedClass_KeepsTheNewerField()
    {
        if (!HasChangeTracking) return;
        var (country, _, id) = await SeedNestedAsync();

        await WithStrategyAsync(PropsSaveStrategy.ChangeTracking, async () =>
        {
            var obj = (await Redb.LoadAsync<OlderModelNestedOlderProps>(id))!;
            obj.Props.Place!.City = "Paris";
            await Redb.SaveAsync(obj);
            return 0;
        });

        (await ValuesAsync(country, "_String")).Should().Be(1, "City is updated in place and Country stays");
        (await Redb.LoadAsync<OlderModelNestedOlderProps>(id))!.Props.Place!.City.Should().Be("Paris");
    }

    [Fact]
    public async Task OlderProcessSave_ChangeTracking_RemovingAnElement_IsRefused()
    {
        if (!HasChangeTracking) return;
        var (_, note, id) = await SeedNestedAsync();

        var error = await WithStrategyAsync(PropsSaveStrategy.ChangeTracking, async () =>
        {
            var obj = (await Redb.LoadAsync<OlderModelNestedOlderProps>(id))!;
            obj.Props.Lines!.RemoveAt(0);
            try { await Redb.SaveAsync(obj); return (Exception?)null; }
            catch (Exception ex) { return ex; }
        });

        error.Should().BeOfType<redb.Core.Exceptions.RedbPropsClassOlderException>()
            .Which.UnknownFields.Should().Contain("Lines.Note");
        (await ValuesAsync(note, "_String")).Should().Be(2, "nothing was written");
    }
}
