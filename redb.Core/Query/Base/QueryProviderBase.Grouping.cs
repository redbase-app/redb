using System.Text.Json;
using Microsoft.Extensions.Logging;
using redb.Core.Query.Aggregation;
using redb.Core.Query.Grouping;
using redb.Core.Query.QueryExpressions;

namespace redb.Core.Query.Base;

/// <summary>
/// QueryProviderBase: GroupBy functionality
/// </summary>
public abstract partial class QueryProviderBase
{
    /// <summary>
    /// GroupBy aggregation with a facet-JSON filter, built by the provider through its v2-pvt module. The base asked
    /// the legacy aggregate_grouped function, which no shipped dialect has.
    /// </summary>
    public abstract Task<JsonDocument?> ExecuteGroupedAggregateAsync(
        long schemeId,
        IEnumerable<GroupFieldRequest> groupFields,
        IEnumerable<AggregateRequest> aggregations,
        string? filterJson = null,
        string? havingJson = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// Performs GroupBy aggregation with FilterExpression (Pro version).
    /// Free version fallback: converts FilterExpression to facet-JSON and calls the string-based method.
    /// </summary>
    public virtual async Task<JsonDocument?> ExecuteGroupedAggregateAsync(
        long schemeId,
        IEnumerable<GroupFieldRequest> groupFields,
        IEnumerable<AggregateRequest> aggregations,
        FilterExpression? filter,
        string? havingJson = null, CancellationToken cancellationToken = default)
    {
        // Free version fallback: convert FilterExpression to facet-JSON
        var filterJson = filter != null ? _facetBuilder.BuildFacetFilters(filter) : null;
        return await ExecuteGroupedAggregateAsync(schemeId, groupFields, aggregations, filterJson, havingJson);
    }

    /// <summary>
    /// Grouping over the elements of an array. Every provider that supports GroupByArray overrides it; a provider
    /// that does not refuses with its own name instead of answering with nothing.
    /// </summary>
    public virtual Task<JsonDocument> ExecuteArrayGroupQueryAsync(
        ArrayGroupQuery query, CancellationToken cancellationToken = default)
        => throw new NotSupportedException($"GroupByArray is not supported by {GetType().Name}.");

    /// <summary>
    /// SQL of <see cref="ExecuteArrayGroupQueryAsync"/>; see there.
    /// </summary>
    public virtual Task<string> GetArrayGroupQuerySqlAsync(
        ArrayGroupQuery query, CancellationToken cancellationToken = default)
        => throw new NotSupportedException($"GroupByArray is not supported by {GetType().Name}.");
}
