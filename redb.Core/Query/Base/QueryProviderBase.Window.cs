using System.Text.Json;
using Microsoft.Extensions.Logging;
using redb.Core.Query.QueryExpressions;
using redb.Core.Query.Window;

namespace redb.Core.Query.Base;

/// <summary>
/// QueryProviderBase: Window Functions
/// </summary>
public abstract partial class QueryProviderBase
{
    /// <summary>
    /// A query with window functions and a facet-JSON filter, built by the provider through its v2-pvt module. The
    /// base asked the legacy query_with_window function, which no shipped dialect has.
    /// </summary>
    public abstract Task<JsonDocument?> ExecuteWindowQueryAsync(
        long schemeId,
        IEnumerable<WindowFieldRequest> selectFields,
        IEnumerable<WindowFuncRequest> windowFuncs,
        IEnumerable<WindowFieldRequest> partitionBy,
        IEnumerable<WindowOrderRequest> orderBy,
        string? filterJson = null,
        string? frameJson = null,
        int? take = null,
        int? skip = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// SQL preview for window query.
    /// Base implementation returns placeholder (overridden in Pro).
    /// </summary>
    public virtual Task<string> GetWindowSqlPreviewAsync(
        long schemeId,
        IEnumerable<WindowFieldRequest> selectFields,
        IEnumerable<WindowFuncRequest> windowFuncs,
        IEnumerable<WindowFieldRequest> partitionBy,
        IEnumerable<WindowOrderRequest> orderBy,
        string? filterJson = null,
        string? frameJson = null,
        int? take = null,
        int? skip = null, CancellationToken cancellationToken = default)
    {
        // Base version uses SQL function, no direct SQL preview available
        return Task.FromResult($"-- Window SQL Preview not available in Open Source version\n-- SchemeId: {schemeId}\n-- Use Pro version for SQL preview");
    }

    /// <summary>
    /// Execute window query with FilterExpression (Pro version).
    /// Free fallback: converts FilterExpression to facet-JSON.
    /// </summary>
    public virtual async Task<JsonDocument?> ExecuteWindowQueryAsync(
        long schemeId,
        IEnumerable<WindowFieldRequest> selectFields,
        IEnumerable<WindowFuncRequest> windowFuncs,
        IEnumerable<WindowFieldRequest> partitionBy,
        IEnumerable<WindowOrderRequest> orderBy,
        FilterExpression? filter,
        string? frameJson = null,
        int? take = null,
        int? skip = null, CancellationToken cancellationToken = default)
    {
        var filterJson = filter != null ? _facetBuilder.BuildFacetFilters(filter) : null;
        return await ExecuteWindowQueryAsync(schemeId, selectFields, windowFuncs, partitionBy, orderBy, filterJson, frameJson, take, skip);
    }

    /// <summary>
    /// SQL preview for window query with FilterExpression (Pro version).
    /// Free: converts FilterExpression to facet-JSON, as the execution does.
    /// </summary>
    public virtual Task<string> GetWindowSqlPreviewAsync(
        long schemeId,
        IEnumerable<WindowFieldRequest> selectFields,
        IEnumerable<WindowFuncRequest> windowFuncs,
        IEnumerable<WindowFieldRequest> partitionBy,
        IEnumerable<WindowOrderRequest> orderBy,
        FilterExpression? filter,
        string? frameJson = null,
        int? take = null,
        int? skip = null, CancellationToken cancellationToken = default)
    {
        var filterJson = filter != null ? _facetBuilder.BuildFacetFilters(filter) : null;
        return GetWindowSqlPreviewAsync(schemeId, selectFields, windowFuncs, partitionBy, orderBy, filterJson, frameJson, take, skip, cancellationToken);
    }
}
