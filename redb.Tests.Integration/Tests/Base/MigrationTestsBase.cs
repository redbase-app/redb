using Microsoft.Extensions.DependencyInjection;
using redb.Core;
using redb.Core.Exceptions;
using redb.Core.Models.Entities;
using redb.Core.Pro.Migration;
using redb.Core.Pro.Query;
using redb.Tests.Integration.Models;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// Pro data-migration suite (ComputedFrom): apply, idempotency, dry-run and history.
/// <para>
/// Written because this feature had no test coverage on any provider, which is why a real defect
/// went unnoticed: on SQLite the <c>_migrations</c> history table was never created (PG/MSSql get it
/// from the concatenated redb_init.sql, SQLite has no such concatenation), so the executor's very
/// first statement — the idempotency probe — failed with "no such table".
/// </para>
/// </summary>
public abstract class MigrationTestsBase
{
    protected readonly IRedbService Redb;
    private readonly ISqlDialectPro _dialect;

    protected MigrationTestsBase(IRedbService redb, IServiceProvider services)
    {
        Redb = redb;
        _dialect = services.GetRequiredService<ISqlDialectPro>();
    }

    /// <summary>
    /// Clears the migration history for this scheme so each test starts from a known state
    /// (the executor is idempotent by design — a leftover row would make it skip).
    /// </summary>
    private async Task<long> ResetAsync()
    {
        var scheme = await Redb.SyncSchemeAsync<MigrationProbeProps>();

        await Redb.Context.ExecuteAsync($"DELETE FROM _migrations WHERE _scheme_id = {scheme.Id}");
        await Redb.Context.ExecuteAsync(
            $"DELETE FROM _values WHERE _id_object IN (SELECT _id FROM _objects WHERE _id_scheme = {scheme.Id})");
        await Redb.Context.ExecuteAsync($"DELETE FROM _objects WHERE _id_scheme = {scheme.Id}");

        return scheme.Id;
    }

    private async Task<long> SeedAsync(long quantity, double price)
    {
        var obj = new RedbObject<MigrationProbeProps>
        {
            name = $"migration-probe-{quantity}x{price}",
            Props = new MigrationProbeProps { Quantity = quantity, Price = price, TotalPrice = 0 }
        };

        obj.id = await Redb.SaveAsync(obj);
        return obj.id;
    }

    private Task<long?> HistoryCountAsync(long schemeId) =>
        Redb.Context.ExecuteScalarAsync<long?>(
            $"SELECT COUNT(*) FROM _migrations WHERE _scheme_id = {schemeId}");

    [Fact]
    public async Task Migrate_ComputedFrom_RecalculatesTheField()
    {
        await ResetAsync();
        var id = await SeedAsync(quantity: 3, price: 10.5);

        var results = await Redb.MigrateAsync<MigrationProbeProps, MigrationProbeMigration>(_dialect);

        results.Should().NotBeEmpty();
        results.Should().OnlyContain(r => r.Success, "a failing migration reports Success=false with Error set");

        var loaded = await Redb.LoadAsync<MigrationProbeProps>(id);
        loaded!.Props.TotalPrice.Should().BeApproximately(31.5, 0.0001);
    }

    [Fact]
    public async Task Migrate_WritesHistoryRow()
    {
        var schemeId = await ResetAsync();
        await SeedAsync(quantity: 2, price: 4);

        (await HistoryCountAsync(schemeId)).Should().Be(0);

        await Redb.MigrateAsync<MigrationProbeProps, MigrationProbeMigration>(_dialect, appliedBy: "tests");

        (await HistoryCountAsync(schemeId)).Should().Be(1, "applying a migration must record it in _migrations");
    }

    [Fact]
    public async Task Migrate_Twice_IsIdempotent()
    {
        var schemeId = await ResetAsync();
        await SeedAsync(quantity: 5, price: 2);

        await Redb.MigrateAsync<MigrationProbeProps, MigrationProbeMigration>(_dialect);
        var second = await Redb.MigrateAsync<MigrationProbeProps, MigrationProbeMigration>(_dialect);

        second.Should().OnlyContain(r => r.Success);
        second.Should().Contain(r => r.Skipped, "the history row must make the second run a no-op");
        (await HistoryCountAsync(schemeId)).Should().Be(1, "a skipped run must not add a second row");
    }

    [Fact]
    public async Task Migrate_DryRun_ChangesNothing()
    {
        var schemeId = await ResetAsync();
        var id = await SeedAsync(quantity: 7, price: 3);

        var results = await Redb.MigrateAsync<MigrationProbeProps, MigrationProbeMigration>(_dialect, dryRun: true);

        results.Should().OnlyContain(r => r.Success);

        var loaded = await Redb.LoadAsync<MigrationProbeProps>(id);
        loaded!.Props.TotalPrice.Should().Be(0, "dry-run must not touch the data");
        (await HistoryCountAsync(schemeId)).Should().Be(0, "dry-run must not record an applied migration");
    }

    // ---- DefaultValue, Transform, ComputedFrom onto a [RedbUnique] field, and When(...) ----

    /// <summary>Empties a scheme of the suite: its history, values and objects.</summary>
    private async Task<long> ResetSchemeAsync<TProps>() where TProps : class, new()
    {
        var scheme = await Redb.SyncSchemeAsync<TProps>();

        await Redb.Context.ExecuteAsync($"DELETE FROM _migrations WHERE _scheme_id = {scheme.Id}");
        await Redb.Context.ExecuteAsync(
            $"DELETE FROM _values WHERE _id_object IN (SELECT _id FROM _objects WHERE _id_scheme = {scheme.Id})");
        await Redb.Context.ExecuteAsync($"DELETE FROM _objects WHERE _id_scheme = {scheme.Id}");

        return scheme.Id;
    }

    private async Task<long> SaveEditProbeAsync(string? status, string? phone)
    {
        var obj = new RedbObject<MigrationEditProbeProps>
        {
            name = "migration-edit-probe",
            Props = new MigrationEditProbeProps { Status = status, Phone = phone }
        };
        obj.id = await Redb.SaveAsync(obj);
        return obj.id;
    }

    private async Task<long> SaveUniqueProbeAsync(long quantity, double price, double totalPrice)
    {
        var obj = new RedbObject<MigrationUniqueProbeProps>
        {
            name = $"migration-unique-probe-{quantity}x{price}",
            Props = new MigrationUniqueProbeProps { Quantity = quantity, Price = price, TotalPrice = totalPrice }
        };
        obj.id = await Redb.SaveAsync(obj);
        return obj.id;
    }

    private async Task<long> RootStructureIdAsync(long schemeId, string name) =>
        (await Redb.Context.ExecuteScalarAsync<long?>(
            $"SELECT _id FROM _structures WHERE _id_scheme = {schemeId} AND _name = '{name}' AND _id_parent IS NULL"))!.Value;

    /// <summary>The stored double of a root field, read from the row itself (no cache in between).</summary>
    private Task<double?> StoredDoubleAsync(long objectId, long structureId) =>
        Redb.Context.ExecuteScalarAsync<double?>(
            $"SELECT _Double FROM _values WHERE _id_object = {objectId} AND _id_structure = {structureId}");

    /// <summary>The stored string of a root field, read from the row itself (no cache in between).</summary>
    private Task<string?> StoredStringAsync(long objectId, long structureId) =>
        Redb.Context.ExecuteScalarAsync<string?>(
            $"SELECT _String FROM _values WHERE _id_object = {objectId} AND _id_structure = {structureId}");

    /// <summary>
    /// DefaultValue and Transform do not run in this line: a clear refusal, the same in a dry run, that changes nothing,
    /// leaves no history row and does not break the transaction of the caller.
    /// </summary>
    [Fact]
    public async Task Migrate_DefaultValueOrTransform_IsRefused_AndWritesNothing()
    {
        var schemeId = await ResetSchemeAsync<MigrationEditProbeProps>();
        var id = await SaveEditProbeAsync(status: "Pending", phone: "555-01-02");
        var status = await RootStructureIdAsync(schemeId, nameof(MigrationEditProbeProps.Status));
        var phone = await RootStructureIdAsync(schemeId, nameof(MigrationEditProbeProps.Phone));
        await Redb.Context.ExecuteAsync($"UPDATE _values SET _String = NULL WHERE _id_object = {id} AND _id_structure = {status}");

        await using (var transaction = await Redb.Context.BeginTransactionAsync())
        {
            foreach (var dryRun in new[] { true, false })
            {
                Refused(await Redb.MigrateAsync<MigrationEditProbeProps, MigrationDefaultValueMigration>(_dialect, dryRun: dryRun));
                Refused(await Redb.MigrateAsync<MigrationEditProbeProps, MigrationTransformMigration>(_dialect, dryRun: dryRun));
            }
            (await StoredStringAsync(id, phone)).Should().Be("555-01-02", "the transaction of the caller goes on");
            await transaction.CommitAsync();
        }

        (await StoredStringAsync(id, status)).Should().BeNull();
        (await StoredStringAsync(id, phone)).Should().Be("555-01-02");
        (await HistoryCountAsync(schemeId)).Should().Be(0);

        static void Refused(IEnumerable<MigrationResult> results)
        {
            var result = results.Should().ContainSingle().Which;
            result.Success.Should().BeFalse();
            result.Error.Should().Contain("4.8");
        }
    }

    [Fact]
    public async Task Migrate_ComputedFrom_WritesATextOfAnyAlphabet()
    {
        var schemeId = await ResetSchemeAsync<MigrationEditProbeProps>();
        var id = await SaveEditProbeAsync(status: "Pending", phone: null);
        var status = await RootStructureIdAsync(schemeId, nameof(MigrationEditProbeProps.Status));
        await Redb.Context.ExecuteAsync($"UPDATE _values SET _String = NULL WHERE _id_object = {id} AND _id_structure = {status}");

        var results = await Redb.MigrateAsync<MigrationEditProbeProps, MigrationUnicodeLiteralMigration>(_dialect);

        results.Should().OnlyContain(r => r.Success, "{0}", string.Join(" | ", results.Select(r => r.Error)));
        (await StoredStringAsync(id, status)).Should().Be(MigrationUnicodeLiteralMigration.Text);
    }

    [Fact]
    public async Task Migrate_ComputedFrom_OnAUniqueField_LeavesNoKeyOfTheOldValue()
    {
        await ResetSchemeAsync<MigrationUniqueProbeProps>();
        var migrated = await SaveUniqueProbeAsync(quantity: 3, price: 10.5, totalPrice: 0);

        var results = await Redb.MigrateAsync<MigrationUniqueProbeProps, MigrationUniqueProbeMigration>(_dialect);
        results.Should().OnlyContain(r => r.Success, "a failing migration reports Success=false with Error set: {0}",
            string.Join(" | ", results.Select(r => r.Error)));

        // The migrated object no longer holds 0: another object may take it.
        var act = () => SaveUniqueProbeAsync(quantity: 1, price: 1, totalPrice: 0);
        await act.Should().NotThrowAsync("the key of the value the migration replaced must not stay behind");

        // The new value gets its key back by the recomputation the sync runs for keyless rows.
        var report = await Redb.RecomputeUniqueAsync<MigrationUniqueProbeProps>(nameof(MigrationUniqueProbeProps.TotalPrice));
        report.HasDuplicates.Should().BeFalse();
        var taken = () => SaveUniqueProbeAsync(quantity: 2, price: 2, totalPrice: 31.5);
        await taken.Should().ThrowAsync<RedbUniqueViolationException>($"object {migrated} holds 31.5 after the recomputation");
    }

    [Fact]
    public async Task Migrate_TransformWhenNotYetApplied_IsRefusedBeforeAnyWrite()
    {
        var schemeId = await ResetSchemeAsync<MigrationEditProbeProps>();
        var id = await SaveEditProbeAsync(status: "Pending", phone: "12-34");
        var status = await RootStructureIdAsync(schemeId, nameof(MigrationEditProbeProps.Status));
        var phone = await RootStructureIdAsync(schemeId, nameof(MigrationEditProbeProps.Phone));
        await Redb.Context.ExecuteAsync($"UPDATE _values SET _String = NULL WHERE _id_object = {id} AND _id_structure = {status}");

        foreach (var dryRun in new[] { false, true })
        {
            var act = () => Redb.MigrateAsync<MigrationEditProbeProps, MigrationWhenTransformMigration>(_dialect, dryRun: dryRun);
            var refusal = await act.Should().ThrowAsync<InvalidOperationException>();
            refusal.Which.Message.Should().Contain(nameof(MigrationWhenTransformMigration))
                .And.Contain($"{nameof(MigrationEditProbeProps)}.{nameof(MigrationEditProbeProps.Phone)}")
                .And.Contain("When(...)");
        }

        (await StoredStringAsync(id, status)).Should().BeNull("the DefaultValue listed before the refused migration did not run");
        (await StoredStringAsync(id, phone)).Should().Be("12-34");
        (await HistoryCountAsync(schemeId)).Should().Be(0);
    }

    [Fact]
    public async Task Migrate_WhenNotYetApplied_IsRefusedBeforeAnyWrite()
    {
        var schemeId = await ResetAsync();
        var few = await SeedAsync(quantity: 2, price: 10);
        var many = await SeedAsync(quantity: 5, price: 10);
        var price = await RootStructureIdAsync(schemeId, nameof(MigrationProbeProps.Price));
        var total = await RootStructureIdAsync(schemeId, nameof(MigrationProbeProps.TotalPrice));

        foreach (var dryRun in new[] { false, true })
        {
            var act = () => Redb.MigrateAsync<MigrationProbeProps, MigrationWhenComputedMigration>(_dialect, dryRun: dryRun);
            var refusal = await act.Should().ThrowAsync<InvalidOperationException>();
            refusal.Which.Message.Should().Contain(nameof(MigrationWhenComputedMigration))
                .And.Contain($"{nameof(MigrationProbeProps)}.{nameof(MigrationProbeProps.Price)}")
                .And.Contain("When(...)");
        }

        foreach (var id in new[] { few, many })
        {
            (await StoredDoubleAsync(id, price)).Should().Be(10, "the condition is not applied, so nothing is written");
            (await StoredDoubleAsync(id, total)).Should().Be(0, "the ComputedFrom listed before the refused migration did not run");
        }
        (await HistoryCountAsync(schemeId)).Should().Be(0);
    }

    [Fact]
    public async Task Migrate_WhenAlreadyApplied_DoesNotBlock()
    {
        var schemeId = await ResetAsync();
        var id = await SeedAsync(quantity: 5, price: 10);
        var price = await RootStructureIdAsync(schemeId, nameof(MigrationProbeProps.Price));
        var total = await RootStructureIdAsync(schemeId, nameof(MigrationProbeProps.TotalPrice));

        // The same ComputedFrom without the condition: the history row an earlier version wrote for the When migration.
        await Redb.MigrateAsync<MigrationProbeProps, MigrationDoublePriceMigration>(_dialect);

        var results = await Redb.MigrateAsync<MigrationProbeProps, MigrationWhenComputedMigration>(_dialect);

        results.Should().OnlyContain(r => r.Success, "{0}", string.Join(" | ", results.Select(r => r.Error)));
        results.Should().Contain(r => r.PropertyName == nameof(MigrationProbeProps.Price) && r.Skipped);
        (await StoredDoubleAsync(id, price)).Should().Be(20);
        (await StoredDoubleAsync(id, total)).Should().Be(100);
        (await HistoryCountAsync(schemeId)).Should().Be(2);
    }

    [Fact]
    public async Task Migrate_ComputedFromWithCoalesceOnItself_FillsOnlyTheEmptyValues()
    {
        var schemeId = await ResetSchemeAsync<MigrationEditProbeProps>();
        var empty = await SaveEditProbeAsync(status: "Pending", phone: null);
        var kept = await SaveEditProbeAsync(status: "Closed", phone: null);
        var status = await RootStructureIdAsync(schemeId, nameof(MigrationEditProbeProps.Status));
        await Redb.Context.ExecuteAsync($"UPDATE _values SET _String = NULL WHERE _id_object = {empty} AND _id_structure = {status}");

        var results = await Redb.MigrateAsync<MigrationEditProbeProps, MigrationCoalesceComputedMigration>(_dialect);

        results.Should().OnlyContain(r => r.Success, "{0}", string.Join(" | ", results.Select(r => r.Error)));
        (await StoredStringAsync(empty, status)).Should().Be("Active");
        (await StoredStringAsync(kept, status)).Should().Be("Closed");
    }
}