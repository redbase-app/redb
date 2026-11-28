namespace redb.Examples.Models;

/// <summary>
/// One timed pass of one example in one run, kept in the results database as a child of the example's
/// <see cref="ExampleResultProps"/> object. <see cref="ExampleResultProps.Results"/> holds only the latest
/// pass per platform; these objects keep every run, so the times can be laid out over runs.
/// </summary>
/// <remarks>
/// No <c>[RedbScheme]</c> attribute on purpose: start-up syncs every attributed scheme into the database it
/// opens, and this scheme belongs to the results database only. It is synced there explicitly
/// (<see cref="Output.ExampleRunLog.SaveAsync"/>) and lives under its full type name.
/// </remarks>
public class ExampleRunProps
{
    /// <summary>Example id without the twin suffix: E015 for both E015 and E015_ef.</summary>
    public string ExampleId { get; set; } = string.Empty;

    /// <summary>"redb" or "ef".</summary>
    public string Engine { get; set; } = string.Empty;

    /// <summary>"Pro" or "Free" for redb; null for EF Core.</summary>
    public string? Edition { get; set; }

    /// <summary>"postgres", "sqlite" or "mssql".</summary>
    public string Provider { get; set; } = string.Empty;

    /// <summary>The Pro planner (EnablePvtPrefilter) of the run; null for redb Free and EF Core.</summary>
    public bool? Planner { get; set; }

    /// <summary>"first", "repeat" or "cache".</summary>
    public string Pass { get; set; } = string.Empty;

    /// <summary>The platform key of the pass, the key it has in <see cref="ExampleResultProps.Results"/>.</summary>
    public string Platform { get; set; } = string.Empty;

    /// <summary>The example's measured time in milliseconds; null when the engine cannot do the example.</summary>
    public long? TimeMs { get; set; }

    /// <summary>Rows (objects) the example returned or processed, when the example reports it.</summary>
    public int? Count { get; set; }

    /// <summary>Database round trips the example made.</summary>
    public int? Queries { get; set; }

    /// <summary>"OK", "N/A: reason" or the error.</summary>
    public string? Status { get; set; }

    /// <summary>Start of the run (UTC), the same for every pass of the run.</summary>
    public DateTimeOffset RunAt { get; set; }

    /// <summary>Id of the run, the same for every pass of the run.</summary>
    public Guid RunId { get; set; }

    /// <summary>Version of the engine: redb for redb passes, EF Core for EF passes.</summary>
    public string? Version { get; set; }
}
