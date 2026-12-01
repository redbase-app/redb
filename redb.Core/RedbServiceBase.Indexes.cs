using Microsoft.Extensions.Logging;
using redb.Core.Models;

namespace redb.Core;

// The index check and the repair (CheckBaseIndexesAsync, RepairBaseIndexesAsync, CheckBaseIndexesOnStart). The expected
// indexes are a table per provider, generated from a fresh database of this build and pinned by a test against one; the
// actual ones come from the catalog in one read. Start-up only reports: an operator may have dropped an index on purpose.
public abstract partial class RedbServiceBase
{
    /// <summary>
    /// Whether this service moved the database to the module version of this build (created the schema, or applied the
    /// module bundle), and from which version: null for a database it created. A Pro module builds its indexes at such a
    /// step only, and only when the step comes from below the version that brought them; at any other start a missing
    /// one is reported by the index check, not built.
    /// </summary>
    protected (bool Applied, string? From) ModuleStep { get; private set; }

    /// <summary>
    /// Whether the module step of this start (<see cref="ModuleStep"/>) is the one that brings a set of module indexes
    /// introduced at <paramref name="since"/>: a database created now, or one coming from a module older than that.
    /// </summary>
    protected bool ModuleStepBrings(string since)
        => ModuleStep.Applied && (string.IsNullOrEmpty(ModuleStep.From) || Data.ModuleCompatibility.IsNewer(since, ModuleStep.From));

    /// <summary>
    /// The indexes a fresh database of this build has, for the provider (and with Pro, the module indexes in use). Empty
    /// where the provider has no table: the check then reports nothing.
    /// </summary>
    protected virtual IReadOnlyList<RedbExpectedIndex> ExpectedIndexes => Array.Empty<RedbExpectedIndex>();

    /// <summary>
    /// Every index of the redb tables as the catalog has it: name, table, uniqueness, key and included columns, and
    /// whether it is valid. Read through <see cref="Query.ISqlDialect.Schema_SelectIndexShapes"/>.
    /// </summary>
    protected virtual async Task<IReadOnlyList<RedbIndexShape>> ReadIndexShapesAsync(CancellationToken cancellationToken)
    {
        var sql = SqlDialect.Schema_SelectIndexShapes();
        if (string.IsNullOrEmpty(sql))
            return Array.Empty<RedbIndexShape>();
        var rows = await _context.QueryAsync<IndexShapeRow>(sql, Array.Empty<object>(), cancellationToken);
        return rows.Select(r => new RedbIndexShape
        {
            Name = r.Name ?? string.Empty,
            Table = r.Table ?? string.Empty,
            IsUnique = r.IsUnique,
            KeyColumns = Split(r.KeyColumnsCsv),
            IncludedColumns = Split(r.IncludedColumnsCsv),
            IsValid = r.IsValid,
        }).ToList();

        static IReadOnlyList<string> Split(string? csv) => string.IsNullOrWhiteSpace(csv)
            ? Array.Empty<string>()
            : csv.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
                .Select(c => c.ToLowerInvariant()).ToArray();
    }

    /// <inheritdoc />
    public async Task<RedbIndexReport> CheckBaseIndexesAsync(CancellationToken cancellationToken = default)
    {
        var expected = ExpectedIndexes;
        if (expected.Count == 0)
            return new RedbIndexReport(Array.Empty<RedbIndexFinding>(), 0);
        return RedbIndexComparer.Compare(expected, await ReadIndexShapesAsync(cancellationToken));
    }

    /// <inheritdoc />
    public async Task<RedbIndexRepairResult> RepairBaseIndexesAsync(IReadOnlyCollection<string>? names = null,
        bool allowOffline = false, CancellationToken cancellationToken = default)
    {
        bool Wanted(RedbIndexFinding f) => names == null || names.Contains(f.Name, StringComparer.OrdinalIgnoreCase);

        await using (await AcquireSchemaLockAsync(cancellationToken))
        {
            // Asked again under the lock: another process may have built some meanwhile.
            var report = await CheckBaseIndexesAsync(cancellationToken);
            var differs = report.Findings.Where(f => f.State == RedbIndexState.Differs && Wanted(f)).ToList();
            var todo = report.Repairable.Where(Wanted).ToList();
            if (todo.Count == 0)
                return new RedbIndexRepairResult(Array.Empty<string>(), differs, Array.Empty<string>(), null);

            var refusal = await RefuseIndexBuildAsync(allowOffline, cancellationToken);
            if (refusal != null)
            {
                var statements = todo.Select(f => IndexBuildStatement(f.Expected, online: false)).ToList();
                _logger?.LogWarning("Indexes not built: {Reason} Statements: {Statements}", refusal, string.Join("; ", statements));
                return new RedbIndexRepairResult(Array.Empty<string>(), todo.Concat(differs).ToList(), statements, refusal);
            }

            var built = new List<string>();
            foreach (var finding in todo)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (finding.State == RedbIndexState.Invalid)
                    await ExecuteIndexDdlAsync(IndexDropStatement(finding.Expected), cancellationToken);
                var statement = IndexBuildStatement(finding.Expected, online: !allowOffline || await CanBuildOnlineAsync(cancellationToken));
                _logger?.LogInformation("Building index {Index}: {Statement}", finding.Name, statement);
                await ExecuteIndexDdlAsync(statement, cancellationToken);
                built.Add(finding.Name);
            }
            return new RedbIndexRepairResult(built, differs, Array.Empty<string>(), null);
        }
    }

    /// <summary>
    /// Why the repair must not build here, or null when it may. The base answer is null; SQL Server refuses on an edition
    /// without ONLINE index operations unless <paramref name="allowOffline"/> is set.
    /// </summary>
    protected virtual Task<string?> RefuseIndexBuildAsync(bool allowOffline, CancellationToken cancellationToken)
        => Task.FromResult<string?>(null);

    /// <summary>Whether the engine builds an index online (SQL Server: the edition). True elsewhere.</summary>
    protected virtual Task<bool> CanBuildOnlineAsync(CancellationToken cancellationToken) => Task.FromResult(true);

    /// <summary>
    /// The statement that builds <paramref name="index"/>: the provider's own form of <see cref="RedbExpectedIndex.CreateSql"/>
    /// (PostgreSQL CONCURRENTLY, SQL Server ONLINE = ON when <paramref name="online"/>).
    /// </summary>
    protected virtual string IndexBuildStatement(RedbExpectedIndex index, bool online) => index.CreateSql;

    /// <summary>The statement that drops an INVALID leftover of <paramref name="index"/> (PostgreSQL).</summary>
    protected virtual string IndexDropStatement(RedbExpectedIndex index) => $"DROP INDEX IF EXISTS \"{index.Name}\"";

    /// <summary>Runs an index statement; PostgreSQL runs it on a connection of its own, outside any transaction.</summary>
    protected virtual Task ExecuteIndexDdlAsync(string sql, CancellationToken cancellationToken)
        => _context.ExecuteAsync(sql);

    /// <summary>
    /// The start-up step of <c>CheckBaseIndexesOnStart</c>: one catalog read, one Warning naming what differs, nothing
    /// built. A failure of the read is logged and the start goes on.
    /// </summary>
    protected async Task ReportIndexesOnStartAsync()
    {
        if (!_configuration.CheckBaseIndexesOnStart || ExpectedIndexes.Count == 0)
            return;
        try
        {
            var report = await CheckBaseIndexesAsync();
            if (report.IsClean)
                return;
            _logger?.LogWarning(
                "{Count} of {Expected} expected indexes are missing, INVALID or defined otherwise: {Findings}. " +
                "Nothing is built at start-up; RepairBaseIndexesAsync or 'redb indexes repair' builds the missing ones, " +
                "CheckBaseIndexesOnStart = false silences this line.",
                report.Findings.Count, report.ExpectedCount, string.Join("; ", report.Findings));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogWarning(ex, "The index check at start-up failed; the start goes on.");
        }
    }

    private sealed class IndexShapeRow
    {
        public string? Name { get; set; }
        public string? Table { get; set; }
        public bool IsUnique { get; set; }
        public string? KeyColumnsCsv { get; set; }
        public string? IncludedColumnsCsv { get; set; }
        public bool IsValid { get; set; } = true;
    }
}
