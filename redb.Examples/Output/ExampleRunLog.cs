using System.Reflection;
using Microsoft.EntityFrameworkCore;
using redb.Core;
using redb.Core.Models.Entities;
using redb.Examples.Models;

namespace redb.Examples.Output;

/// <summary>
/// The run history of the examples: every pass of every example in every run, stored in the results database as
/// <see cref="ExampleRunProps"/> objects under the example's <see cref="ExampleResultProps"/> object.
/// </summary>
public static class ExampleRunLog
{
    /// <summary>
    /// One <see cref="ExampleRunProps"/> per stored pass of <paramref name="runs"/>. A skipped result is left out,
    /// as it is left out of <see cref="ExampleResultProps.Results"/>.
    /// </summary>
    /// <param name="runs">The passes of the run under their platform keys (postgres.pro, sqlite.pro.cache, postgres.ef.repeat...).</param>
    /// <param name="runAt">Start of the run.</param>
    /// <param name="runId">Id of the run.</param>
    /// <param name="planner">The Pro planner setting of the run (EnablePvtPrefilter), recorded on redb Pro passes only.</param>
    public static List<ExampleRunProps> Build(
        IEnumerable<(string Platform, ExampleResult Result)> runs, DateTimeOffset runAt, Guid runId, bool planner)
    {
        var redbVersion = VersionOf(typeof(IRedbService));
        var efVersion = VersionOf(typeof(DbContext));
        var rows = new List<ExampleRunProps>();

        foreach (var (platform, result) in runs.Where(r => !r.Result.Skipped))
        {
            // platform key: <provider>[.pro|.ef][.repeat|.cache]
            var parts = platform.Split('.');
            var isEf = parts.Length > 1 && parts[1] == "ef";
            var isPro = parts.Length > 1 && parts[1] == "pro";
            var pass = parts.Length > 1 && parts[^1] is "repeat" or "cache" ? parts[^1] : "first";

            rows.Add(new ExampleRunProps
            {
                ExampleId = result.Id.EndsWith("_ef", StringComparison.OrdinalIgnoreCase) ? result.Id[..^3] : result.Id,
                Engine = isEf ? "ef" : "redb",
                Edition = isEf ? null : isPro ? "Pro" : "Free",
                Provider = parts[0],
                Planner = isPro ? planner : null,
                Pass = pass,
                Platform = platform,
                TimeMs = result.NotSupported ? null : result.ElapsedMs,
                Count = result.Count,
                Queries = result.Queries,
                Status = result.NotSupported ? $"N/A: {result.Output.FirstOrDefault()}"
                    : result.Success ? "OK" : (result.Error ?? "FAIL"),
                RunAt = runAt,
                RunId = runId,
                Version = isEf ? efVersion : redbVersion
            });
        }

        return rows;
    }

    /// <summary>
    /// Saves the passes of the run in one batch, each under the result object of its example. The result objects
    /// must be saved already (they carry their ids).
    /// </summary>
    /// <param name="resultsDb">The results database.</param>
    /// <param name="resultByKey">The example result objects by example id (E015).</param>
    /// <param name="runs">The passes of the run.</param>
    /// <param name="runAt">Start of the run.</param>
    /// <param name="runId">Id of the run.</param>
    /// <param name="planner">The Pro planner setting of the run.</param>
    public static async Task SaveAsync(
        IRedbService resultsDb,
        IReadOnlyDictionary<string, RedbObject<ExampleResultProps>> resultByKey,
        IEnumerable<(string Platform, ExampleResult Result)> runs,
        DateTimeOffset runAt, Guid runId, bool planner)
    {
        var rows = Build(runs, runAt, runId, planner);
        if (rows.Count == 0)
            return;

        await resultsDb.SyncSchemeAsync<ExampleRunProps>();

        var objects = rows.Select(row => new RedbObject<ExampleRunProps>
        {
            Name = $"{row.ExampleId} {row.Platform}",
            ParentId = resultByKey[row.ExampleId].Id,
            ValueDatetime = row.RunAt,
            Props = row
        }).ToList();

        await resultsDb.SaveAsync(objects);
        Console.WriteLine($"Run history saved: {objects.Count} pass(es), run {runId:N} at {runAt:u}");
    }

    private static string VersionOf(Type type) =>
        type.Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion.Split('+')[0]
        ?? type.Assembly.GetName().Version?.ToString()
        ?? "?";
}
