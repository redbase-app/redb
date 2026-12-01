using Microsoft.Extensions.Logging;
using redb.Core.Models;
using redb.Core.Models.Contracts;
using redb.Core.Models.Entities;
using redb.Core.Utils;

namespace redb.Core.Providers.Base;

public abstract partial class SchemeSyncProviderBase
{
    /// <inheritdoc />
    public Task<RedbDropReport> DropUnknownStructuresAsync<TProps>(bool dryRun = true, CancellationToken cancellationToken = default)
        where TProps : class
        => GuardSchemeSyncAsync(() => DropUnknownStructuresCoreAsync<TProps>(dryRun, cancellationToken), cancellationToken);

    private async Task<RedbDropReport> DropUnknownStructuresCoreAsync<TProps>(bool dryRun, CancellationToken cancellationToken)
        where TProps : class
    {
        var scheme = await GetSchemeByTypeAsync<TProps>(cancellationToken)
            ?? throw new InvalidOperationException(
                $"No scheme is stored for {typeof(TProps).FullName}: synchronise it before dropping its structures.");
        var stored = await Context.QueryFirstOrDefaultAsync<RedbScheme>(Sql.Schemes_SelectById(), new object[] { scheme.Id }, cancellationToken);
        var classVersion = GetRedbSchemeAttribute<TProps>()?.Version ?? 0;
        var storedVersion = stored?.Version ?? 0;
        if (classVersion < storedVersion)
            throw new Exceptions.RedbPropsClassOlderException(scheme.Name, typeof(TProps), classVersion, storedVersion);

        var structures = await Context.QueryAsync<RedbStructure>(Sql.Structures_SelectByScheme(), new object[] { scheme.Id }, cancellationToken);
        var known = ClassStructureIds(typeof(TProps), structures.Cast<IRedbStructure>().ToList());
        var byId = structures.ToDictionary(s => s.Id);
        string PathOf(RedbStructure s) => s.IdParent is { } p && byId.TryGetValue(p, out var parent) ? PathOf(parent) + "." + s.Name : s.Name;
        var unknown = structures.Where(s => !known.Contains(s.Id)).ToList();

        var items = new List<RedbDropReportItem>();
        foreach (var s in unknown.OrderBy(PathOf, StringComparer.Ordinal))
        {
            var values = await Context.ExecuteScalarAsync<long?>(
                $"SELECT COUNT(*) FROM _values WHERE _id_structure = {s.Id}", Array.Empty<object>(), cancellationToken) ?? 0;
            items.Add(new RedbDropReportItem(PathOf(s), s.Id, values, false));
        }

        if (!dryRun && unknown.Count > 0)
        {
            BeforeSchemeWrite();
            await Context.ExecuteAsync(Sql.Structures_DeleteByIds(unknown.Select(s => s.Id).ToList()), Array.Empty<object>(), cancellationToken);
            await Context.ExecuteAsync(Sql.Schemes_SyncMetadataCache(), new object[] { scheme.Id }, cancellationToken);
            var remaining = await Context.QueryAsync<RedbStructure>(Sql.Structures_SelectBySchemeShort(), new object[] { scheme.Id }, cancellationToken);
            await Context.ExecuteAsync(Sql.Schemes_UpdateHash(),
                new object[] { SchemeHashCalculator.ComputeSchemeStructureHash(remaining), scheme.Id }, cancellationToken);
            InvalidateStructureTreeCache(scheme.Id);
            Cache.InvalidateScheme(scheme.Id);
            Cache.InvalidateScheme(scheme.Name);
            items = items.Select(i => i with { Deleted = true }).ToList();
        }

        var report = new RedbDropReport(scheme.Name, scheme.Id, classVersion, storedVersion, dryRun, items);
        if (items.Count > 0)
            Logger?.LogWarning("REDB DropUnknownStructuresAsync: {Report}", report.ToString());
        return report;
    }
}
