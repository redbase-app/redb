using Microsoft.Extensions.Logging;
using redb.Core.Models;

namespace redb.Core;

// The index check and the repair (CheckBaseIndexesAsync, RepairBaseIndexesAsync, CheckBaseIndexesOnStart). The expected
// indexes are a table per provider, generated from a fresh database of this build and pinned by a test against one; the
// actual ones come from the catalog in one read. Start-up only reports: an operator may have dropped an index on purpose.
public abstract partial class RedbServiceBase
{
    /// <summary>
    /// The schema version the database states and the one this build requires, when the database is behind; null when
    /// it is current or newer. PostgreSQL and SQL Server state it through the module function.
    /// </summary>
    protected virtual async Task<(string? Deployed, string Required)?> OutdatedSchemaAsync(CancellationToken cancellationToken)
    {
        var versionFn = SqlDialect.Query_PvtModuleVersionFunction();
        var required = SqlDialect.Query_PvtRequiredVersion();
        if (string.IsNullOrEmpty(versionFn) || string.IsNullOrWhiteSpace(required))
            return null;
        var deployed = await ReadPvtModuleVersionAsync(versionFn, cancellationToken);
        return string.Equals(deployed, required, StringComparison.Ordinal) || Data.ModuleCompatibility.IsNewer(deployed, required)
            ? null
            : (deployed, required);
    }

    /// <summary>How the operator brings a schema that is behind up to date, the closing sentence of the refusal.</summary>
    protected virtual string SchemaUpgradeAdvice =>
        "Bring the schema up to date first: start an application of this redb version on the database once, or have the "
        + "schema owner run the script of `redb schema --upgrade`, then check or repair the indexes again.";

    /// <summary>
    /// The index check and the repair compare the database with the indexes of this build, which may name columns an
    /// older schema lacks: on such a database they stop with <see cref="Exceptions.RedbSchemaOutdatedException"/>, and
    /// on one without the schema with <see cref="Exceptions.RedbSchemaMissingException"/>, before any statement of
    /// their own. Neither upgrades anything.
    /// </summary>
    private async Task RefuseIndexWorkOnOutdatedSchemaAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!await TableExistsAsync("_schemes"))
            throw new Exceptions.RedbSchemaMissingException(DatabaseTypeName);
        if (await OutdatedSchemaAsync(cancellationToken) is not { } outdated)
            return;
        throw new Exceptions.RedbSchemaOutdatedException(DatabaseTypeName, outdated.Deployed, outdated.Required,
            "the index check compares with the indexes of this version and does not upgrade the schema", SchemaUpgradeAdvice);
    }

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
        await RefuseIndexWorkOnOutdatedSchemaAsync(cancellationToken);
        return await CompareBaseIndexesAsync(cancellationToken);
    }

    private async Task<RedbIndexReport> CompareBaseIndexesAsync(CancellationToken cancellationToken)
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

        await RefuseIndexWorkOnOutdatedSchemaAsync(cancellationToken);
        await using (await AcquireSchemaLockAsync(cancellationToken))
        {
            // Asked again under the lock: another process may have built some meanwhile.
            var report = await CompareBaseIndexesAsync(cancellationToken);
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
            var blocked = new List<RedbIndexFinding>();
            var duplicates = new List<RedbIndexDuplicate>();
            foreach (var finding in todo)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var found = await FindValueIndexDuplicatesAsync(finding.Expected, cancellationToken);
                if (found.Count > 0)
                {
                    _logger?.LogWarning("Index {Index} not built: {Count} places hold more than one row, first {First}.",
                        finding.Name, found.Count, found[0]);
                    blocked.Add(finding);
                    duplicates.AddRange(found);
                    continue;
                }
                if (finding.State == RedbIndexState.Invalid)
                    await ExecuteIndexDdlAsync(IndexDropStatement(finding.Expected), cancellationToken);
                var statement = IndexBuildStatement(finding.Expected, online: !allowOffline || await CanBuildOnlineAsync(cancellationToken));
                _logger?.LogInformation("Building index {Index}: {Statement}", finding.Name, statement);
                await ExecuteIndexDdlAsync(statement, cancellationToken);
                built.Add(finding.Name);
            }
            if (blocked.Count == 0)
                return new RedbIndexRepairResult(built, differs, Array.Empty<string>(), null);
            var reason = $"Some places in _values hold more than one row where a unique index allows one, so "
                         + $"{string.Join(", ", blocked.Select(f => f.Name))} not built; nothing was deleted. Duplicates lists the places.";
            return new RedbIndexRepairResult(built, blocked.Concat(differs).ToList(), Array.Empty<string>(), reason, duplicates);
        }
    }

    /// <summary>
    /// The places a unique index of <c>_values</c> keyed on the object and the structure would refuse: read through
    /// <see cref="Query.ISqlDialect.Schema_SelectValueIndexDuplicates"/> with the index's own key and filter. Empty for
    /// any other index and where the provider does not look.
    /// </summary>
    private async Task<IReadOnlyList<RedbIndexDuplicate>> FindValueIndexDuplicatesAsync(RedbExpectedIndex index,
        CancellationToken cancellationToken)
    {
        if (!index.IsUnique || !string.Equals(index.Table, "_values", StringComparison.OrdinalIgnoreCase)
            || !index.KeyColumns.Contains("_id_object", StringComparer.OrdinalIgnoreCase)
            || !index.KeyColumns.Contains("_id_structure", StringComparer.OrdinalIgnoreCase))
            return Array.Empty<RedbIndexDuplicate>();
        var where = index.CreateSql.LastIndexOf(" WHERE ", StringComparison.OrdinalIgnoreCase);
        var predicate = where < 0 ? null : index.CreateSql[(where + " WHERE ".Length)..];
        var sql = SqlDialect.Schema_SelectValueIndexDuplicates(index.KeyColumns, predicate);
        if (string.IsNullOrEmpty(sql))
            return Array.Empty<RedbIndexDuplicate>();
        var rows = await _context.QueryAsync<DuplicateRow>(sql, Array.Empty<object>(), cancellationToken);
        return rows.Select(r => new RedbIndexDuplicate(index.Name, r.ObjectId, r.StructureId, r.Rows)).ToList();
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

    private sealed class DuplicateRow
    {
        public long ObjectId { get; set; }
        public long StructureId { get; set; }
        public long Rows { get; set; }
    }
}
