using System;
using System.Threading;
using redb.Core.Models.Configuration;

namespace redb.Core.Query;

/// <summary>
/// The query planner (<see cref="RedbServiceConfiguration.EnablePvtPrefilter"/>) switched for a block of code:
/// <c>using (redb.WithQueryPlanner(false)) { ... }</c>. The configuration is one object per process, and changing it
/// changes every concurrent request; a block changes only the calling flow (an <see cref="AsyncLocal{T}"/>), the awaits
/// and tasks inside it included, and disposing it restores what was in effect before. Blocks nest.
/// <para>
/// Pro reads the planner through <see cref="IsEnabled"/>; Free has no planner and ignores it.
/// </para>
/// </summary>
public static class QueryPlannerScope
{
    private sealed class Restore : IDisposable
    {
        private readonly bool? _previous;
        private bool _disposed;

        public Restore(bool? previous) => _previous = previous;

        public void Dispose()
        {
            if (_disposed) return;
            _disposed = true;
            Current.Value = _previous;
        }
    }

    private static readonly AsyncLocal<bool?> Current = new();

    /// <summary>The value set by the innermost block of the calling flow; null outside any block.</summary>
    public static bool? BlockValue => Current.Value;

    /// <summary>Whether the planner is on for the calling flow: the innermost block, else the configuration.</summary>
    public static bool IsEnabled(RedbServiceConfiguration configuration) => Current.Value ?? configuration.EnablePvtPrefilter;

    private sealed class NoChange : IDisposable
    {
        public void Dispose() { }
    }

    /// <summary>The block of a tier without a planner: it changes nothing.</summary>
    internal static IDisposable Unchanged { get; } = new NoChange();

    /// <summary>Sets the planner for a block of the calling flow; disposing restores the previous value.</summary>
    internal static IDisposable Push(bool enabled)
    {
        var previous = Current.Value;
        Current.Value = enabled;
        return new Restore(previous);
    }
}
