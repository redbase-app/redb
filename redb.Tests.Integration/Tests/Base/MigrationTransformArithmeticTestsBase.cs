using AwesomeAssertions.Execution;
using Microsoft.Extensions.DependencyInjection;
using redb.Core;
using redb.Core.Attributes;
using redb.Core.Models.Entities;
using redb.Core.Pro.Migration;
using redb.Core.Pro.Query;

namespace redb.Tests.Integration.Tests.Base;

[RedbScheme("Migrations: transform arithmetic probe", Name = "migration_transform_arithmetic_probe")]
public class MigrationTransformArithmeticProbeProps
{
    public long Amount { get; set; }
    public long? Bonus { get; set; }
    public long Total { get; set; }
    public bool Flag { get; set; }
}

public class MigrationTransformMultiply : IRedbMigration<MigrationTransformArithmeticProbeProps>
{
    public void Configure(IMigrationBuilder<MigrationTransformArithmeticProbeProps> builder) =>
        builder.Property(p => p.Amount).Transform(v => v * 2);
}

public class MigrationTransformAdd : IRedbMigration<MigrationTransformArithmeticProbeProps>
{
    public void Configure(IMigrationBuilder<MigrationTransformArithmeticProbeProps> builder) =>
        builder.Property(p => p.Amount).Transform(v => v + 1);
}

public class MigrationTransformParameterOnTheRight : IRedbMigration<MigrationTransformArithmeticProbeProps>
{
    public void Configure(IMigrationBuilder<MigrationTransformArithmeticProbeProps> builder) =>
        builder.Property(p => p.Amount).Transform(v => 100 - v);
}

public class MigrationTransformMixed : IRedbMigration<MigrationTransformArithmeticProbeProps>
{
    public void Configure(IMigrationBuilder<MigrationTransformArithmeticProbeProps> builder) =>
        builder.Property(p => p.Amount).Transform(v => 2 * (v + 3) - 1);
}

public class MigrationComputedWithCoalesce : IRedbMigration<MigrationTransformArithmeticProbeProps>
{
    public void Configure(IMigrationBuilder<MigrationTransformArithmeticProbeProps> builder) =>
        builder.Property(p => p.Total).ComputedFrom(p => p.Amount + (p.Bonus ?? 0));
}

public class MigrationTransformAddCaptured : IRedbMigration<MigrationTransformArithmeticProbeProps>
{
    public void Configure(IMigrationBuilder<MigrationTransformArithmeticProbeProps> builder)
    {
        var step = 40L;
        builder.Property(p => p.Amount).Transform(v => step + v);
    }
}

public class MigrationComputedWithCapturedOnTheLeft : IRedbMigration<MigrationTransformArithmeticProbeProps>
{
    public void Configure(IMigrationBuilder<MigrationTransformArithmeticProbeProps> builder)
    {
        var step = 40L;
        builder.Property(p => p.Total).ComputedFrom(p => step + p.Amount);
    }
}

public class MigrationComputedNegated : IRedbMigration<MigrationTransformArithmeticProbeProps>
{
    public void Configure(IMigrationBuilder<MigrationTransformArithmeticProbeProps> builder) =>
        builder.Property(p => p.Total).ComputedFrom(p => -p.Amount);
}

public class MigrationTransformNegated : IRedbMigration<MigrationTransformArithmeticProbeProps>
{
    public void Configure(IMigrationBuilder<MigrationTransformArithmeticProbeProps> builder) =>
        builder.Property(p => p.Amount).Transform(v => -v);
}

public class MigrationTransformNot : IRedbMigration<MigrationTransformArithmeticProbeProps>
{
    public void Configure(IMigrationBuilder<MigrationTransformArithmeticProbeProps> builder) =>
        builder.Property(p => p.Flag).Transform(v => !v);
}

/// <summary>
/// A migration expression is computed whole or refused: no part of it is left out. Transform does not run in this line,
/// whatever its expression: it fails and changes nothing.
/// </summary>
public abstract class MigrationTransformArithmeticTestsBase
{
    private readonly IRedbService _redb;
    private readonly ISqlDialectPro _dialect;

    protected MigrationTransformArithmeticTestsBase(IRedbService redb, IServiceProvider services)
    {
        _redb = redb;
        _dialect = services.GetRequiredService<ISqlDialectPro>();
    }

    [Fact]
    public async Task Transform_WithArithmetic_Fails_AndWritesNothing()
    {
        using var scope = new AssertionScope();
        await FailsAsync<MigrationTransformMultiply>();
        await FailsAsync<MigrationTransformAdd>();
        await FailsAsync<MigrationTransformParameterOnTheRight>();
        await FailsAsync<MigrationTransformMixed>();
        await FailsAsync<MigrationTransformAddCaptured>();
        await FailsAsync<MigrationTransformNegated>();
        await FailsAsync<MigrationTransformNot>();
    }

    [Fact]
    public async Task ComputedFrom_CoalesceInsideAnOperator_KeepsWhatCameBeforeIt()
    {
        var (results, _) = await RunAsync<MigrationComputedWithCoalesce>();
        var total = (await _redb.LoadAsync<MigrationTransformArithmeticProbeProps>(_lastId))!.Props.Total;
        using (new AssertionScope())
        {
            results.Should().OnlyContain(r => r.Success, "the computation compiles and runs");
            total.Should().Be(8, "Amount 5 plus Bonus 3");
        }
    }

    [Fact]
    public async Task ComputedFrom_ACapturedVariableOnTheLeft_IsAdded()
    {
        var (results, _) = await RunAsync<MigrationComputedWithCapturedOnTheLeft>();
        using (new AssertionScope())
        {
            results.Should().OnlyContain(r => r.Success, "the computation compiles and runs");
            (await StoredAsync()).Total.Should().Be(45);
        }
    }

    /// <summary>A negation has no translation: it is refused and nothing is written, never run without its sign.</summary>
    [Fact]
    public async Task ComputedFrom_ANegation_IsRefused_AndWritesNothing()
    {
        using var scope = new AssertionScope();
        (await FailsAsync<MigrationComputedNegated>()).Should().Contain("not supported");
    }

    private async Task<string?> FailsAsync<TMigration>() where TMigration : IRedbMigration<MigrationTransformArithmeticProbeProps>, new()
    {
        var (results, _) = await RunAsync<TMigration>();
        results.Should().ContainSingle(typeof(TMigration).Name).Which.Success.Should().BeFalse(typeof(TMigration).Name);
        var stored = await StoredAsync();
        (stored.Amount, stored.Total, stored.Flag).Should().Be((5, -1, true), typeof(TMigration).Name);
        return results[0].Error;
    }

    private async Task<MigrationTransformArithmeticProbeProps> StoredAsync() =>
        (await _redb.LoadAsync<MigrationTransformArithmeticProbeProps>(_lastId))!.Props;

    private long _lastId;

    private async Task<(List<MigrationResult> Results, long Amount)> RunAsync<TMigration>()
        where TMigration : IRedbMigration<MigrationTransformArithmeticProbeProps>, new()
    {
        var scheme = await _redb.SyncSchemeAsync<MigrationTransformArithmeticProbeProps>();
        await _redb.Context.ExecuteAsync($"DELETE FROM _migrations WHERE _scheme_id = {scheme.Id}");
        await _redb.Context.ExecuteAsync(
            $"DELETE FROM _values WHERE _id_object IN (SELECT _id FROM _objects WHERE _id_scheme = {scheme.Id})");
        await _redb.Context.ExecuteAsync($"DELETE FROM _objects WHERE _id_scheme = {scheme.Id}");
        var id = await _redb.SaveAsync(new RedbObject<MigrationTransformArithmeticProbeProps>
            { name = "transform-arithmetic", Props = new MigrationTransformArithmeticProbeProps { Amount = 5, Bonus = 3, Total = -1, Flag = true } });
        _lastId = id;

        var results = await _redb.MigrateAsync<MigrationTransformArithmeticProbeProps, TMigration>(_dialect);
        var amount = (await _redb.LoadAsync<MigrationTransformArithmeticProbeProps>(id))!.Props.Amount;
        return (results, amount);
    }
}
