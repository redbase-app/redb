using redb.Core.Attributes;
using redb.Core.Pro.Migration;

namespace redb.Tests.Integration.Models;

/// <summary>
/// Props for the Pro data-migration suite: TotalPrice is recomputed from Quantity * Price.
/// </summary>
[RedbScheme("Миграции: пробный объект", Name = "migration_probe")]
public class MigrationProbeProps
{
    public long Quantity { get; set; }
    public double Price { get; set; }
    public double TotalPrice { get; set; }
}

/// <summary>
/// The migration under test — the canonical ComputedFrom case from the Pro docs.
/// </summary>
public class MigrationProbeMigration : IRedbMigration<MigrationProbeProps>
{
    public void Configure(IMigrationBuilder<MigrationProbeProps> builder)
    {
        builder.Property(p => p.TotalPrice)
               .ComputedFrom(p => p.Quantity * p.Price);
    }
}

/// <summary>
/// Props for the DefaultValue and Transform migrations: one string field each, so the two
/// migrations of the suite never touch each other's rows.
/// </summary>
[RedbScheme("Migrations: default value and transform probe", Name = "migration_edit_probe")]
public class MigrationEditProbeProps
{
    public string? Status { get; set; }
    public string? Phone { get; set; }
    public bool Enabled { get; set; }
    public DateTime? Due { get; set; }
    public DateTimeOffset? Seen { get; set; }
}

/// <summary>DefaultValue of a DateTime and a DateTimeOffset: the literal must be what the engine stores.</summary>
public class MigrationDateDefaultValueMigration : IRedbMigration<MigrationEditProbeProps>
{
    public static readonly DateTime DueDefault = new(2026, 5, 17, 10, 30, 15, DateTimeKind.Utc);
    public static readonly DateTimeOffset SeenDefault = new(2026, 5, 17, 13, 30, 15, TimeSpan.FromHours(3));

    public void Configure(IMigrationBuilder<MigrationEditProbeProps> builder)
    {
        builder.Property(p => p.Due).DefaultValue(DueDefault);
        builder.Property(p => p.Seen).DefaultValue(SeenDefault);
    }
}

/// <summary>DefaultValue: fills the stored rows of Status that hold no value.</summary>
public class MigrationDefaultValueMigration : IRedbMigration<MigrationEditProbeProps>
{
    public void Configure(IMigrationBuilder<MigrationEditProbeProps> builder)
    {
        builder.Property(p => p.Status).DefaultValue("Active");
    }
}

/// <summary>DefaultValue of a bool: the literal is the engine's own (SQL Server has no TRUE).</summary>
public class MigrationBoolDefaultValueMigration : IRedbMigration<MigrationEditProbeProps>
{
    public void Configure(IMigrationBuilder<MigrationEditProbeProps> builder)
    {
        builder.Property(p => p.Enabled).DefaultValue(true);
    }
}

/// <summary>Transform: rewrites Phone in place.</summary>
public class MigrationTransformMigration : IRedbMigration<MigrationEditProbeProps>
{
    public void Configure(IMigrationBuilder<MigrationEditProbeProps> builder)
    {
        builder.Property(p => p.Phone).Transform(v => v.Replace("-", ""));
    }
}

/// <summary>
/// Props for ComputedFrom on a [RedbUnique] target: the migration rewrites the value, so the stored key
/// of the old value must not stay behind.
/// </summary>
[RedbScheme("Migrations: computed unique key probe", Name = "migration_unique_probe")]
public class MigrationUniqueProbeProps
{
    public long Quantity { get; set; }
    public double Price { get; set; }

    [RedbUnique]
    public double TotalPrice { get; set; }
}

/// <summary>ComputedFrom onto the key field.</summary>
public class MigrationUniqueProbeMigration : IRedbMigration<MigrationUniqueProbeProps>
{
    public void Configure(IMigrationBuilder<MigrationUniqueProbeProps> builder)
    {
        builder.Property(p => p.TotalPrice)
               .ComputedFrom(p => p.Quantity * p.Price);
    }
}

/// <summary>
/// A plain DefaultValue, then the Transform of <see cref="MigrationTransformMigration"/> under When(...): this version
/// does not apply the condition, so the list is refused before its first migration writes.
/// </summary>
public class MigrationWhenTransformMigration : IRedbMigration<MigrationEditProbeProps>
{
    public void Configure(IMigrationBuilder<MigrationEditProbeProps> builder)
    {
        builder.Property(p => p.Status).DefaultValue("Active");
        builder.Property(p => p.Phone).When(p => p.Status == "Pending").Transform(v => v.Replace("-", ""));
    }
}

/// <summary>The advice of the refusal for a condition on an empty value: ?? in ComputedFrom, no When.</summary>
public class MigrationCoalesceComputedMigration : IRedbMigration<MigrationEditProbeProps>
{
    public void Configure(IMigrationBuilder<MigrationEditProbeProps> builder)
    {
        builder.Property(p => p.Status).ComputedFrom(p => p.Status ?? "Active");
    }
}
