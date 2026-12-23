using System;
using System.Collections.Generic;
using System.Linq;
using System.Linq.Expressions;
using System.Threading;
using System.Threading.Tasks;
using redb.Core.Models.Entities;
using redb.Core.Models.Contracts;
using redb.Core.Query.QueryExpressions;
using redb.Core.Query.FacetFilters;
using redb.Core.Caching;

namespace redb.Core.Query.Base;

/// <summary>
/// Base tree queryable for hierarchical LINQ queries.
/// Extends RedbQueryable with tree operation support.
/// </summary>
public class TreeQueryableBase<TProps> : RedbQueryable<TProps>
    where TProps : class, new()
{
    protected readonly ITreeQueryProvider _treeProvider;
    internal ITreeQueryProvider TreeProvider => _treeProvider;
    protected readonly TreeQueryContext<TProps> _treeContext;
    private readonly IFacetFilterBuilder _facetBuilder;

    public TreeQueryableBase(
        ITreeQueryProvider provider,
        TreeQueryContext<TProps> context,
        IFilterExpressionParser filterParser,
        IOrderingExpressionParser orderingParser,
        IFacetFilterBuilder? facetBuilder = null)
        : base(provider, context, filterParser, orderingParser)
    {
        _treeProvider = provider;
        _treeContext = context;
        _facetBuilder = facetBuilder ?? new FacetFilterBuilder();
    }

    /// <summary>
    /// Creates a new instance with the specified context. Override in derived classes.
    /// </summary>
    protected virtual TreeQueryableBase<TProps> CreateInstance(TreeQueryContext<TProps> context)
    {
        return new TreeQueryableBase<TProps>(_treeProvider, context, _filterParser, _orderingParser, _facetBuilder);
    }

    // ===== TREE BASE METHODS OVERRIDE =====

    public override IRedbQueryable<TProps> Where(Expression<Func<TProps, bool>> predicate)
    {
        var newContext = _treeContext.Clone();
        var filterExpression = _filterParser.ParseFilter(predicate);

        // FIX: Check for empty filter (Where(x => false))
        if (IsEmptyFilter(filterExpression))
        {
            newContext.IsEmpty = true;
        }

        // If there's already a filter, combine with AND
        if (newContext.Filter != null)
        {
            newContext.Filter = new LogicalExpression(
                LogicalOperator.And,
                new[] { newContext.Filter, filterExpression }
            );
        }
        else
        {
            newContext.Filter = filterExpression;
        }

        // FIX: Return PostgresTreeQueryable, not base RedbQueryable
        return CreateInstance(newContext);
    }

    public override IRedbQueryable<TProps> WhereRedb(Expression<Func<IRedbObject, bool>> predicate)
    {
        if (predicate == null)
            throw new ArgumentNullException(nameof(predicate));

        var newContext = _treeContext.Clone();
        var filterExpression = _filterParser.ParseRedbFilter(predicate);

        // Check for empty filter
        if (IsEmptyFilter(filterExpression))
        {
            newContext.IsEmpty = true;
        }

        // If there's already a filter, combine with AND
        if (newContext.Filter != null)
        {
            newContext.Filter = new LogicalExpression(
                LogicalOperator.And,
                new[] { newContext.Filter, filterExpression }
            );
        }
        else
        {
            newContext.Filter = filterExpression;
        }

        return CreateInstance(newContext);
    }

    // ===== OVERRIDE SORTING METHODS TO PRESERVE TREE CONTEXT =====

    /// <summary>
    /// FIX ISSUE #4: Override OrderBy to preserve Tree context
    /// Base OrderBy returns RedbQueryable and loses Tree context!
    /// RETURNS: IOrderedTreeQueryable (inherits from IOrderedRedbQueryable + preserves Tree methods)
    /// </summary>
    public override IOrderedRedbQueryable<TProps> OrderBy<TKey>(Expression<Func<TProps, TKey>> keySelector)
    {
        var newContext = _treeContext.Clone();
        newContext.Orderings.Clear(); // OrderBy replaces previous sorting

        var ordering = _orderingParser.ParseOrdering(keySelector, SortDirection.Ascending);
        newContext.Orderings.Add(ordering);

        // CORRECT: PostgresTreeQueryable implements IOrderedTreeQueryable : IOrderedRedbQueryable
        // Return as IOrderedRedbQueryable, but actually it's PostgresTreeQueryable!
        return CreateInstance(newContext);
    }

    /// <summary>
    /// FIX ISSUE #4: Override OrderByDescending for Tree context
    /// </summary>
    public override IOrderedRedbQueryable<TProps> OrderByDescending<TKey>(Expression<Func<TProps, TKey>> keySelector)
    {
        var newContext = _treeContext.Clone();
        newContext.Orderings.Clear(); // OrderByDescending replaces previous sorting

        var ordering = _orderingParser.ParseOrdering(keySelector, SortDirection.Descending);
        newContext.Orderings.Add(ordering);

        // FIX: Return PostgresTreeQueryable, preserving Tree context!
        return CreateInstance(newContext);
    }

    /// <summary>
    /// FIX ISSUE #4: Override ThenBy for Tree context
    /// </summary>
    public override IOrderedRedbQueryable<TProps> ThenBy<TKey>(Expression<Func<TProps, TKey>> keySelector)
    {
        var newContext = _treeContext.Clone();

        var ordering = _orderingParser.ParseOrdering(keySelector, SortDirection.Ascending);
        newContext.Orderings.Add(ordering); // ThenBy adds to existing sorting

        // FIX: Return PostgresTreeQueryable, preserving Tree context!
        return CreateInstance(newContext);
    }

    /// <summary>
    /// FIX ISSUE #4: Override ThenByDescending for Tree context
    /// </summary>
    public override IOrderedRedbQueryable<TProps> ThenByDescending<TKey>(Expression<Func<TProps, TKey>> keySelector)
    {
        var newContext = _treeContext.Clone();

        var ordering = _orderingParser.ParseOrdering(keySelector, SortDirection.Descending);
        newContext.Orderings.Add(ordering); // ThenByDescending adds to existing sorting

        // FIX: Return PostgresTreeQueryable, preserving Tree context!
        return CreateInstance(newContext);
    }

    // ═══════════════════════════════════════════════════════════════════════════
    // SORTING BY BASE RedbObject FIELDS FOR TREE CONTEXT
    // ═══════════════════════════════════════════════════════════════════════════

    public override IOrderedRedbQueryable<TProps> OrderByRedb<TKey>(Expression<Func<IRedbObject, TKey>> keySelector)
    {
        var newContext = _treeContext.Clone();
        newContext.Orderings.Clear();

        var ordering = _orderingParser.ParseRedbOrdering(keySelector, SortDirection.Ascending);
        newContext.Orderings.Add(ordering);

        return CreateInstance(newContext);
    }

    public override IOrderedRedbQueryable<TProps> OrderByDescendingRedb<TKey>(Expression<Func<IRedbObject, TKey>> keySelector)
    {
        var newContext = _treeContext.Clone();
        newContext.Orderings.Clear();

        var ordering = _orderingParser.ParseRedbOrdering(keySelector, SortDirection.Descending);
        newContext.Orderings.Add(ordering);

        return CreateInstance(newContext);
    }

    public override IOrderedRedbQueryable<TProps> ThenByRedb<TKey>(Expression<Func<IRedbObject, TKey>> keySelector)
    {
        var newContext = _treeContext.Clone();

        var ordering = _orderingParser.ParseRedbOrdering(keySelector, SortDirection.Ascending);
        newContext.Orderings.Add(ordering);

        return CreateInstance(newContext);
    }

    public override IOrderedRedbQueryable<TProps> ThenByDescendingRedb<TKey>(Expression<Func<IRedbObject, TKey>> keySelector)
    {
        var newContext = _treeContext.Clone();

        var ordering = _orderingParser.ParseRedbOrdering(keySelector, SortDirection.Descending);
        newContext.Orderings.Add(ordering);

        return CreateInstance(newContext);
    }

    /// <summary>V4 (LAZY Л2): preserve the tree context (the base method would drop it).</summary>
    public override IRedbQueryable<TProps> WithLazyReferences(bool enabled = true)
    {
        var newContext = _treeContext.Clone();
        newContext.LazyReferences = enabled;

        return CreateInstance(newContext);
    }

    // ===== TREE FILTERS =====

    /// <summary>
    /// The scheme of the target type of WhereHasAncestor / WhereHasDescendant, found as Query&lt;T&gt;() finds it: the
    /// metadata cache, then the database. A type the database has no scheme for fails here, as Query&lt;T&gt;() fails for
    /// it: Pro dropped the filter and returned every node, Free ran into a removed legacy path.
    /// </summary>
    private long RequireTargetSchemeId<TTarget>(string filterName)
    {
        var schemeId = _treeProvider is TreeQueryProviderBase provider
            ? provider.ResolveSchemeIdByType(typeof(TTarget))
            : _treeProvider.Cache.GetSchemeIdByClrType(typeof(TTarget));
        if (schemeId is null or 0)
            throw new InvalidOperationException(
                $"{filterName}<{typeof(TTarget).Name}>: scheme for type '{typeof(TTarget).Name}' not found. " +
                "Ensure the type is a [RedbScheme] class and InitializeAsync() was called at startup.");
        return schemeId.Value;
    }

    /// <summary>
    /// Filter by ancestors with polymorphic query support
    /// </summary>
    public override IRedbQueryable<TProps> WhereHasAncestor<TTarget>(
        Expression<Func<TTarget, bool>> ancestorCondition,
        int? maxDepth = null)
    {
        if (ancestorCondition == null)
            throw new ArgumentNullException(nameof(ancestorCondition));

        if (maxDepth.HasValue && maxDepth.Value < 1)
            throw new ArgumentException("maxDepth must be >= 1", nameof(maxDepth));

        var newContext = _treeContext.Clone();
        var targetSchemeId = RequireTargetSchemeId<TTarget>(nameof(WhereHasAncestor));

        // Parse ancestor condition and add tree filter
        var filterExpression = _filterParser.ParseFilter(ancestorCondition);
        var ancestorFilter = new TreeFilter(TreeFilterOperator.HasAncestor)
        {
            FilterConditions = ConvertFilterToJson(filterExpression),
            OriginalFilter = filterExpression,  // Pro: for ProSqlBuilder
            MaxDepth = maxDepth,
            TargetSchemeId = targetSchemeId
        };

        newContext.TreeFilters.Add(ancestorFilter);

        return CreateInstance(newContext);
    }

    /// <summary>
    /// Filter by descendants with polymorphic query support
    /// </summary>
    public override IRedbQueryable<TProps> WhereHasDescendant<TTarget>(
        Expression<Func<TTarget, bool>> descendantCondition,
        int? maxDepth = null)
    {
        if (descendantCondition == null)
            throw new ArgumentNullException(nameof(descendantCondition));

        if (maxDepth.HasValue && maxDepth.Value < 1)
            throw new ArgumentException("maxDepth must be >= 1", nameof(maxDepth));

        var newContext = _treeContext.Clone();
        var targetSchemeId = RequireTargetSchemeId<TTarget>(nameof(WhereHasDescendant));

        // Parse descendant condition and add tree filter
        var filterExpression = _filterParser.ParseFilter(descendantCondition);
        var descendantFilter = new TreeFilter(TreeFilterOperator.HasDescendant)
        {
            FilterConditions = ConvertFilterToJson(filterExpression),
            OriginalFilter = filterExpression,  // Pro: for ProSqlBuilder
            MaxDepth = maxDepth,
            TargetSchemeId = targetSchemeId
        };

        newContext.TreeFilters.Add(descendantFilter);

        return CreateInstance(newContext);
    }

    public override IRedbQueryable<TProps> WhereLevel(int level)
    {
        var newContext = _treeContext.Clone();
        var levelFilter = new TreeFilter(TreeFilterOperator.Level, level);
        newContext.TreeFilters.Add(levelFilter);

        return CreateInstance(newContext);
    }

    public override IRedbQueryable<TProps> WhereLevel(Expression<Func<int, bool>> levelCondition)
    {
        if (levelCondition == null)
            throw new ArgumentNullException(nameof(levelCondition));

        var newContext = _treeContext.Clone();
        var levelFilter = new TreeFilter(TreeFilterOperator.Level);

        // Analyze level condition (e.g.: level => level > 2)
        levelFilter.FilterConditions = ParseLevelCondition(levelCondition);
        newContext.TreeFilters.Add(levelFilter);

        return CreateInstance(newContext);
    }

    public override IRedbQueryable<TProps> WhereRoots()
    {
        var newContext = _treeContext.Clone();
        var rootFilter = new TreeFilter(TreeFilterOperator.IsRoot);
        newContext.TreeFilters.Add(rootFilter);

        return CreateInstance(newContext);
    }

    public override IRedbQueryable<TProps> WhereLeaves()
    {
        var newContext = _treeContext.Clone();
        var leafFilter = new TreeFilter(TreeFilterOperator.IsLeaf);
        newContext.TreeFilters.Add(leafFilter);

        return CreateInstance(newContext);
    }

    public override IRedbQueryable<TProps> WhereChildrenOf(long parentId)
    {
        var newContext = _treeContext.Clone();
        var childrenFilter = new TreeFilter(TreeFilterOperator.ChildrenOf, parentId);
        newContext.TreeFilters.Add(childrenFilter);

        return CreateInstance(newContext);
    }

    public override IRedbQueryable<TProps> WhereChildrenOf(IRedbObject parentObject)
    {
        if (parentObject == null)
            throw new ArgumentNullException(nameof(parentObject));

        return WhereChildrenOf(parentObject.Id);
    }

    public override IRedbQueryable<TProps> WhereDescendantsOf(long ancestorId, int? maxDepth = null)
    {
        var newContext = _treeContext.Clone();
        var descendantsFilter = new TreeFilter(TreeFilterOperator.DescendantsOf, ancestorId)
        {
            MaxDepth = maxDepth
        };
        newContext.TreeFilters.Add(descendantsFilter);

        return CreateInstance(newContext);
    }

    public override IRedbQueryable<TProps> WhereDescendantsOf(IRedbObject ancestorObject, int? maxDepth = null)
    {
        if (ancestorObject == null)
            throw new ArgumentNullException(nameof(ancestorObject));

        return WhereDescendantsOf(ancestorObject.Id, maxDepth);
    }

    // ===== MATERIALIZATION METHODS =====

    /// <summary>
    /// Execute query and get list of objects (base RedbObject)
    /// TreeRedbObject inherits from RedbObject, so direct casting works
    /// </summary>
    public override async Task<List<RedbObject<TProps>>> ToListAsync(CancellationToken cancellationToken = default)
    {
        // Get TreeRedbObject and cast to RedbObject (they are compatible)
        var treeObjects = await ToFlatListAsync(cancellationToken: cancellationToken);
        return treeObjects.Cast<RedbObject<TProps>>().ToList();
    }

    internal override RedbQueryable<TProps> CloneForProjection()
        => CreateInstance(_treeContext.Clone());

    /// <summary>
    /// Override ToListWithProjectionAsync for correct type conversion.
    /// Tree provider returns List&lt;TreeRedbObject&gt;, need Cast to List&lt;RedbObject&gt;.
    /// </summary>
    protected internal override async Task<List<RedbObject<TProps>>> ToListWithProjectionAsync(
        HashSet<long>? projectedStructureIds,
        bool skipPropsLoading = false,
        CancellationToken cancellationToken = default)
    {
        // Set structure_ids in context for provider
        if (projectedStructureIds != null && projectedStructureIds.Count > 0)
        {
            _treeContext.ProjectedStructureIds = projectedStructureIds;
        }

        _treeContext.ProjectionReadsNoProps = projectedStructureIds is { Count: 0 };

        if (skipPropsLoading)
        {
            // FIX: Same logic as RedbQueryable.ToListWithProjectionAsync.
            // Skip Props re-loading and disable lazy loader — projection SQL already
            // returned partial Props in the JSON, deserialized via Props setter.
            _treeContext.SkipPropsLoading = true;
        }

        // Get TreeRedbObject and cast to RedbObject via Cast
        var treeObjects = await ToFlatListAsync(cancellationToken: cancellationToken);
        return treeObjects.Cast<RedbObject<TProps>>().ToList();
    }

    public override async Task<RedbObject<TProps>?> FirstOrDefaultAsync(CancellationToken cancellationToken = default)
    {
        // Limit to 1 record
        var limitedQuery = Take(1);
        var results = await limitedQuery.ToListAsync(cancellationToken: cancellationToken);
        return results.FirstOrDefault();
    }

    public override IRedbQueryable<TProps> Take(int count)
    {
        if (count < 0)
            throw new ArgumentException("Take count must be non-negative", nameof(count));

        var newContext = _treeContext.Clone();
        newContext.Limit = count;

        // FIX: Return PostgresTreeQueryable, preserving Tree context!
        return CreateInstance(newContext);
    }

    public override IRedbQueryable<TProps> Skip(int count)
    {
        if (count < 0)
            throw new ArgumentException("Skip count must be non-negative", nameof(count));

        var newContext = _treeContext.Clone();
        newContext.Offset = count;

        // FIX: Return PostgresTreeQueryable, preserving Tree context!
        return CreateInstance(newContext);
    }

    public override IRedbQueryable<TProps> WhereIn<TValue>(Expression<Func<TProps, TValue>> selector, IEnumerable<TValue> values)
    {
        if (selector == null)
            throw new ArgumentNullException(nameof(selector));
        if (values == null)
            throw new ArgumentNullException(nameof(values));

        var valuesList = values.ToList();
        if (!valuesList.Any())
        {
            // If list is empty, return query that finds nothing
            return Where(_ => false);
        }

        // Create expression: x => values.Contains(selector(x))
        var parameter = selector.Parameters[0];
        var selectorBody = selector.Body;

        // Create constant with list of values
        var valuesConstant = Expression.Constant(valuesList);

        // Create Contains call
        var containsMethod = typeof(List<TValue>).GetMethod("Contains", new[] { typeof(TValue) });
        var containsCall = Expression.Call(valuesConstant, containsMethod!, selectorBody);

        // Create lambda expression
        var lambda = Expression.Lambda<Func<TProps, bool>>(containsCall, parameter);

        return Where(lambda);
    }

    public override IRedbQueryable<TProps> WhereInRedb<TValue>(Expression<Func<IRedbObject, TValue>> selector, IEnumerable<TValue> values)
    {
        if (selector == null)
            throw new ArgumentNullException(nameof(selector));
        if (values == null)
            throw new ArgumentNullException(nameof(values));

        var valuesList = values.ToList();
        if (!valuesList.Any())
        {
            // Empty list = finds nothing
            return WhereRedb(_ => false);
        }

        // Create expression: x => values.Contains(selector(x))
        var parameter = selector.Parameters[0];
        var selectorBody = selector.Body;

        // Create constant with list of values
        var valuesConstant = Expression.Constant(valuesList);

        // Create Contains call
        var containsMethod = typeof(List<TValue>).GetMethod("Contains", new[] { typeof(TValue) });
        var containsCall = Expression.Call(valuesConstant, containsMethod!, selectorBody);

        // Create lambda expression for IRedbObject
        var lambda = Expression.Lambda<Func<IRedbObject, bool>>(containsCall, parameter);

        return WhereRedb(lambda);
    }

    public override IRedbQueryable<TProps> Distinct()
    {
        var newContext = _treeContext.Clone();
        newContext.IsDistinct = true;

        // FIX: Return PostgresTreeQueryable, preserving Tree context!
        return CreateInstance(newContext);
    }

    public override IRedbQueryable<TProps> DistinctRedb()
    {
        var newContext = _treeContext.Clone();
        newContext.IsDistinctRedb = true;

        return CreateInstance(newContext);
    }

    public override IRedbQueryable<TProps> DistinctBy<TKey>(Expression<Func<TProps, TKey>> keySelector)
    {
        if (keySelector == null)
            throw new ArgumentNullException(nameof(keySelector));

        var newContext = _treeContext.Clone();
        var ordering = _orderingParser.ParseOrdering(keySelector, SortDirection.Ascending);
        newContext.DistinctByField = ordering;
        newContext.DistinctByIsBaseField = false;

        // The ordering by the key goes first, once, in the direction the query gave it.
        newContext.PutDistinctKeyFirst(ordering);

        return CreateInstance(newContext);
    }

    public override IRedbQueryable<TProps> DistinctByRedb<TKey>(Expression<Func<IRedbObject, TKey>> keySelector)
    {
        if (keySelector == null)
            throw new ArgumentNullException(nameof(keySelector));

        var newContext = _treeContext.Clone();
        var ordering = _orderingParser.ParseRedbOrdering(keySelector, SortDirection.Ascending);
        newContext.DistinctByField = ordering;
        newContext.DistinctByIsBaseField = true;

        // The ordering by the key goes first, once, in the direction the query gave it.
        newContext.PutDistinctKeyFirst(ordering);

        return CreateInstance(newContext);
    }

    public override IRedbQueryable<TProps> WithMaxRecursionDepth(int depth)
    {
        if (depth < 1)
            throw new ArgumentException("Max recursion depth must be positive", nameof(depth));

        var newContext = _treeContext.Clone();
        newContext.MaxRecursionDepth = depth;

        // FIX: Return PostgresTreeQueryable, preserving Tree context!
        return CreateInstance(newContext);
    }

    /// <summary>Same contract as the flat query: the rows ToListAsync returns, Take and Skip included.</summary>
    public override async Task<int> CountAsync(CancellationToken cancellationToken = default)
    {
        if (!IsPaged(_treeContext))
            return await CountWholeTreeSetAsync(cancellationToken);

        var unpaged = _treeContext.Clone();
        unpaged.Limit = null;
        unpaged.Offset = null;
        var total = await CreateInstance(unpaged).CountWholeTreeSetAsync(cancellationToken);
        return PagedCount(total, _treeContext.Offset, _treeContext.Limit);
    }

    private async Task<int> CountWholeTreeSetAsync(CancellationToken cancellationToken)
    {
        var result = await _treeProvider.ExecuteAsync(BuildCountExpression(), typeof(int), cancellationToken: cancellationToken);
        return (int)result;
    }

    public override async Task<bool> AnyAsync(CancellationToken cancellationToken = default)
    {
        // A paged query has rows only if the page has: Take(0) has none, Skip(n) only past the n-th.
        if (IsPaged(_treeContext))
            return await CountAsync(cancellationToken: cancellationToken) > 0;

        // Asked of the provider as its own operation, as in the flat query: one that can stop at the first node does
        // not count the whole subtree.
        var result = await _treeProvider.ExecuteAsync(BuildCountExpression(), typeof(bool), cancellationToken: cancellationToken);
        return (bool)result;
    }

    public override async Task<bool> AnyAsync(Expression<Func<TProps, bool>> predicate, CancellationToken cancellationToken = default)
    {
        // Create new query with additional filter
        var filteredQuery = Where(predicate);
        return await filteredQuery.AnyAsync(cancellationToken: cancellationToken);
    }

    public override async Task<bool> AllAsync(Expression<Func<TProps, bool>> predicate, CancellationToken cancellationToken = default)
    {
        if (predicate == null)
            throw new ArgumentNullException(nameof(predicate));

        // All() == true if all records satisfy condition. Counts of the whole set, as in the flat query.
        var totalCount = await CountWholeTreeSetAsync(cancellationToken);
        if (totalCount == 0)
            return true; // All elements of empty set satisfy any condition

        var matching = Where(predicate);
        var matchingCount = matching is TreeQueryableBase<TProps> tree
            ? await tree.CountWholeTreeSetAsync(cancellationToken)
            : await matching.CountAsync(cancellationToken: cancellationToken);
        return totalCount == matchingCount;
    }

    // ===== TREE-SPECIFIC METHODS =====

    /// <summary>
    /// Execute query and return filtered objects with populated Parent/Children chains
    /// Loads objects + all parents to root and establishes links
    /// Children contain only objects from the loaded chain
    /// </summary>
    public override async Task<List<TreeRedbObject<TProps>>> ToTreeListAsync(CancellationToken cancellationToken = default)
    {
        // 1. Get filtered objects (with Props via lazy loading)
        var filteredObjects = await ToFlatListAsync(cancellationToken: cancellationToken);
        if (!filteredObjects.Any())
            return new List<TreeRedbObject<TProps>>();

        var filteredIds = filteredObjects.Select(o => o.id).ToList();

        // 2. Get IDs of all parents to root
        var allIds = await _treeProvider.GetIdsWithAncestorsAsync<TProps>(filteredIds, cancellationToken);

        // 3. FIX: Calculate IDs of ONLY parents (that aren't already loaded)
        var parentIds = allIds.Except(filteredIds).ToList();

        List<ITreeRedbObject> allObjectsUntyped;

        if (parentIds.Any())
        {
            // 4. Load ONLY parents (don't reload children!)
            var parents = await _treeProvider.LoadObjectsByIdsAsync(parentIds, _treeContext.PropsDepth, cancellationToken: cancellationToken);

            // 5. Combine parents with already loaded children
            allObjectsUntyped = parents
                .Concat(filteredObjects.Cast<ITreeRedbObject>())
                .ToList();
        }
        else
        {
            // No parents (all objects are root) - use only filteredObjects
            allObjectsUntyped = filteredObjects.Cast<ITreeRedbObject>().ToList();
        }

        // 6. Establish Parent/Children relationships
        BuildRelationshipsUntyped(allObjectsUntyped);

        // 7. Return only filtered objects (filter by TProps type). A set: Contains on the list was a scan per object,
        // quadratic over a large subtree.
        var filteredIdSet = filteredIds.ToHashSet();
        var matchingByIdAndType = allObjectsUntyped
            .Where(o => filteredIdSet.Contains(o.Id) && o is TreeRedbObject<TProps>)
            .Cast<TreeRedbObject<TProps>>()
            .ToList();

        return matchingByIdAndType;
    }

    /// <summary>
    /// Execute query and get list of tree root nodes
    /// Loads objects + all parents to root, establishes links and returns roots
    /// Children contain only objects from the loaded chain
    /// </summary>
    public override async Task<List<ITreeRedbObject>> ToRootListAsync(CancellationToken cancellationToken = default)
    {
        // 1. Get filtered objects (with Props via lazy loading)
        var filteredObjects = await ToFlatListAsync(cancellationToken: cancellationToken);
        if (!filteredObjects.Any())
            return new List<ITreeRedbObject>();

        var filteredIds = filteredObjects.Select(o => o.id).ToList();

        // 2. Get IDs of all parents to root
        var allIds = await _treeProvider.GetIdsWithAncestorsAsync<TProps>(filteredIds, cancellationToken);

        // 3. FIX: Calculate IDs of ONLY parents (that aren't already loaded)
        var parentIds = allIds.Except(filteredIds).ToList();

        List<ITreeRedbObject> allObjects;

        if (parentIds.Any())
        {
            // 4. Load ONLY parents
            var parents = await _treeProvider.LoadObjectsByIdsAsync(parentIds, _treeContext.PropsDepth, cancellationToken: cancellationToken);

            // 5. Combine parents with already loaded children
            allObjects = parents
                .Concat(filteredObjects.Cast<ITreeRedbObject>())
                .ToList();
        }
        else
        {
            // No parents - use only filteredObjects
            allObjects = filteredObjects.Cast<ITreeRedbObject>().ToList();
        }

        // 6. Establish Parent/Children relationships
        BuildRelationshipsUntyped(allObjects);

        // 7. Return roots (ParentId == null)
        return allObjects.Where(o => o.ParentId == null).ToList();
    }

    /// <summary>
    /// Execute query and get flat list of tree objects
    /// </summary>
    public override async Task<List<TreeRedbObject<TProps>>> ToFlatListAsync(CancellationToken cancellationToken = default)
    {
        // Execute query through provider
        var expression = BuildTreeExpression();
        var result = await _treeProvider.ExecuteAsync(expression, typeof(List<TreeRedbObject<TProps>>), cancellationToken: cancellationToken);
        var list = (List<TreeRedbObject<TProps>>)result;
        return list;
    }

    /// <summary>
    /// NEW METHOD: Determines if filter is empty (Where(x => false))
    /// </summary>
    private bool IsEmptyFilter(FilterExpression filter)
    {
        // Check for constant false filter (created for Where(x => false))
        if (filter is ComparisonExpression comparison &&
            comparison.Property.Name == "__constant" &&
            comparison.Property.Type == typeof(bool) &&
            comparison.Operator == ComparisonOperator.Equal &&
            comparison.Value is bool boolValue &&
            boolValue == false)
        {
            return true;
        }

        return false;
    }

    // ===== LINQ METHODS ARE INHERITED FROM BASE CLASS =====
    // REMOVED all duplicated Where/OrderBy/Take/Skip/Distinct methods!
    // Using logic from RedbQueryable - WITHOUT DUPLICATION!

    /// <summary>
    /// Configure maximum search depth in tree
    /// </summary>
    public override IRedbQueryable<TProps> WithMaxDepth(int depth)
    {
        if (depth < 1)
            throw new ArgumentException("Max depth must be positive", nameof(depth));

        return CreateInstance(_treeContext.CloneWithMaxDepth(depth));
    }

    /// <summary>
    /// Configure maximum depth for loading nested RedbObject in Props
    /// </summary>
    public override IRedbQueryable<TProps> WithPropsDepth(int depth)
    {
        if (depth < 1)
            throw new ArgumentException("Props depth must be positive", nameof(depth));

        var newContext = _treeContext.Clone();
        newContext.PropsDepth = depth;
        return CreateInstance(newContext);
    }

    public IRedbProjectedQueryable<TResult> Select<TResult>(Expression<Func<TreeRedbObject<TProps>, TResult>> selector)
    {
        return new TreeProjectedQueryable<TProps, TResult>(this, selector);
    }

    // ===== HELPER METHODS =====

    /// <summary>
    /// Build expression for tree query
    /// </summary>
    protected virtual Expression BuildTreeExpression()
    {
        return Expression.Constant(_treeContext);
    }

    /// <summary>
    /// Converts FilterExpression to JSON dictionary.
    /// Uses FacetFilterBuilder for full operator support.
    /// </summary>
    private Dictionary<string, object> ConvertFilterToJson(FilterExpression filter)
    {
        // Uses FacetFilterBuilder for full operator support
        var facetFiltersJson = _facetBuilder.BuildFacetFilters(filter);

        if (facetFiltersJson == "{}")
            return new Dictionary<string, object>();

        // Parse JSON back to Dictionary
        var result = System.Text.Json.JsonSerializer.Deserialize<Dictionary<string, object>>(facetFiltersJson);
        return result ?? new Dictionary<string, object>();
    }

    /// <summary>
    /// The bounds of a level condition: comparisons of the level with a value (==, &lt;, &lt;=, &gt;, &gt;=) on either
    /// side, joined by &amp;&amp;. The value is read as C# reads it (a variable, a field, an expression of them); a value
    /// on the left turns the operator. Two bounds with one operator keep the stricter one. Anything else is refused.
    /// </summary>
    private static Dictionary<string, object> ParseLevelCondition(Expression<Func<int, bool>> levelCondition)
    {
        var bounds = new Dictionary<string, object>();
        AddLevelBounds(levelCondition.Body, levelCondition.Parameters[0], bounds, levelCondition.Body);
        return bounds;
    }

    private static void AddLevelBounds(Expression node, ParameterExpression level, Dictionary<string, object> bounds, Expression condition)
    {
        if (node is BinaryExpression { NodeType: ExpressionType.AndAlso } both)
        {
            AddLevelBounds(both.Left, level, bounds, condition);
            AddLevelBounds(both.Right, level, bounds, condition);
            return;
        }

        if (node is not BinaryExpression
            {
                NodeType: ExpressionType.Equal or ExpressionType.GreaterThan or ExpressionType.GreaterThanOrEqual
                    or ExpressionType.LessThan or ExpressionType.LessThanOrEqual
            } comparison)
            throw RefuseLevelCondition(condition);

        var levelOnLeft = StripConvert(comparison.Left) == level;
        var other = levelOnLeft ? comparison.Right : comparison.Left;
        if (!levelOnLeft && StripConvert(comparison.Right) != level || ReadsLevel(other, level))
            throw RefuseLevelCondition(condition);

        var value = Expression.Lambda<Func<object?>>(Expression.Convert(other, typeof(object))).Compile()()
            ?? throw new NotSupportedException(
                $"WhereLevel: '{condition}' compares the level with a variable that holds no value; give it a level.");
        var bound = Convert.ToInt32(value);

        var key = (comparison.NodeType, levelOnLeft) switch
        {
            (ExpressionType.Equal, _) => "$eq",
            (ExpressionType.GreaterThan, true) or (ExpressionType.LessThan, false) => "$gt",
            (ExpressionType.GreaterThanOrEqual, true) or (ExpressionType.LessThanOrEqual, false) => "$gte",
            (ExpressionType.LessThan, true) or (ExpressionType.GreaterThan, false) => "$lt",
            _ => "$lte"
        };

        if (bounds.TryGetValue(key, out var earlier))
        {
            var previous = (int)earlier;
            bound = key switch
            {
                "$gt" or "$gte" => Math.Max(previous, bound),
                "$lt" or "$lte" => Math.Min(previous, bound),
                _ when previous == bound => bound,
                _ => throw new NotSupportedException(
                    $"WhereLevel: '{condition}' asks for two different levels at once, which no node has.")
            };
        }
        bounds[key] = bound;

        static Expression StripConvert(Expression e)
        {
            while (e is UnaryExpression { NodeType: ExpressionType.Convert or ExpressionType.ConvertChecked } convert)
                e = convert.Operand;
            return e;
        }
    }

    private static bool ReadsLevel(Expression expression, ParameterExpression level)
    {
        var finder = new LevelReadFinder(level);
        finder.Visit(expression);
        return finder.Found;
    }

    private sealed class LevelReadFinder(ParameterExpression level) : ExpressionVisitor
    {
        public bool Found { get; private set; }

        protected override Expression VisitParameter(ParameterExpression node)
        {
            Found |= node == level;
            return node;
        }
    }

    private static NotSupportedException RefuseLevelCondition(Expression condition) => new(
        $"WhereLevel: '{condition}' is not a level condition it reads. It reads the level compared with a value " +
        "(==, <, <=, >, >=, the value on either side) and such comparisons joined by &&, for example " +
        "level => level >= 1 && level <= 3; for one level use WhereLevel(int).");

    /// <summary>
    /// Establish Parent/Children relationships between loaded objects
    /// Does not filter objects - only establishes bidirectional links
    /// </summary>
    private void BuildRelationships(List<TreeRedbObject<TProps>> objects)
    {
        if (!objects.Any()) return;

        // Create dictionary for fast lookup by ID
        var objectDict = objects.ToDictionary(obj => obj.id, obj => obj);

        // Establish relationships for all objects
        foreach (var obj in objects)
        {
            // Clear Children in case of repeated call
            obj.Children.Clear();
            obj.Parent = null;

            // If parent exists and is in list - establish relationship
            if (obj.parent_id.HasValue && objectDict.TryGetValue(obj.parent_id.Value, out var parent))
            {
                obj.Parent = parent;
                parent.Children.Add(obj);
            }
        }
    }

    /// <summary>
    /// Build Parent/Children relationships for untyped objects
    /// Used for polymorphic trees in ToRootListAsync
    /// </summary>
    private void BuildRelationshipsUntyped(List<ITreeRedbObject> objects)
    {
        if (!objects.Any()) return;

        // Create dictionary for fast lookup by ID
        var objectDict = objects.ToDictionary(obj => obj.Id, obj => obj);

        // Establish relationships for all objects
        foreach (var obj in objects)
        {
            // Clear Children in case of repeated call
            obj.Children.Clear();
            obj.Parent = null;

            // If parent exists and is in list - establish relationship
            if (obj.ParentId.HasValue && objectDict.TryGetValue(obj.ParentId.Value, out var parent))
            {
                obj.Parent = parent;
                parent.Children.Add(obj);
            }
        }
    }

    /// <summary>
    /// Delete objects without loading data
    /// Executes DELETE with filters from query
    /// </summary>
    public override async Task<int> DeleteAsync(CancellationToken cancellationToken = default)
    {
        // 1. Get list of objects by filter
        var objects = await ToListAsync(cancellationToken: cancellationToken);

        if (objects.Count == 0)
            return 0;

        // 2. Extract object IDs
        var objectIds = objects.Select(o => o.Id).ToArray();

        // 3. Delete through provider
        return await _treeProvider.ExecuteTreeDeleteAsync(objectIds, cancellationToken: cancellationToken);
    }

    /// <summary>
    /// Override GroupBy to respect tree context (rootObjectId, maxDepth, ParentIds).
    /// Returns TreeGroupedQueryable that uses tree-aware execution.
    /// </summary>
    public override Grouping.IRedbGroupedQueryable<TKey, TProps> GroupBy<TKey>(
        Expression<Func<TProps, TKey>> keySelector)
    {
        // Return tree-aware grouped queryable that has access to TreeQueryContext
        return new Grouping.TreeGroupedQueryable<TKey, TProps>(
            _treeProvider, _treeContext, keySelector, BuildFilterJson());
    }

    /// <summary>
    /// Override GroupByRedb to respect tree context.
    /// </summary>
    public override Grouping.IRedbGroupedQueryable<TKey, TProps> GroupByRedb<TKey>(
        Expression<Func<IRedbObject, TKey>> keySelector)
    {
        return new Grouping.TreeGroupedQueryable<TKey, TProps>(
            _treeProvider, _treeContext, keySelector, BuildFilterJson(), isBaseFieldGrouping: true);
    }

    /// <summary>
    /// Override GroupByArray to respect tree context: only the elements of the objects of the subtree are grouped.
    /// </summary>
    public override Grouping.IRedbGroupedQueryable<TKey, TItem> GroupByArray<TItem, TKey>(
        Expression<Func<TProps, IEnumerable<TItem>>> arraySelector,
        Expression<Func<TItem, TKey>> keySelector)
    {
        return new Grouping.RedbArrayGroupedQueryable<TKey, TItem, TProps>(
            new Grouping.TreeArrayGroupRunner<TProps>(_treeProvider, _treeContext.Clone()),
            _treeContext.SchemeId, filter: null, arraySelector, keySelector);
    }

    /// <summary>
    /// Override WithWindow to use tree-aware execution.
    /// Returns TreeWindowedQueryable that uses tree-aware execution with CTE.
    /// </summary>
    public override Window.IRedbWindowedQueryable<TProps> WithWindow(
        Action<Window.IWindowSpec<TProps>> windowConfig)
    {
        var filterJson = BuildFilterJson();
        var windowSpec = new Window.WindowSpec<TProps>();
        windowConfig(windowSpec);
        return new Window.TreeWindowedQueryable<TProps>(
            _treeProvider, _treeContext, filterJson, windowSpec);
    }

    // ===== AGGREGATIONS =====
    //
    // SumAsync, AverageAsync, MinAsync, MaxAsync, GetStatisticsAsync, AggregateAsync and their
    // *RedbAsync counterparts all end in the three calls below. Left to the flat provider they
    // aggregated the whole scheme: the root, the depth limit and the tree filters of this query
    // never reached it. A tree aggregate is a tree GROUP BY with no group fields, so all three go
    // through the same call GroupBy already uses, and return its single row.

    /// <inheritdoc />
    protected override async Task<System.Text.Json.JsonDocument?> ExecuteGroupedAggregateCoreAsync(
        IEnumerable<Grouping.GroupFieldRequest> groupFields,
        IEnumerable<Aggregation.AggregateRequest> aggregations,
        CancellationToken cancellationToken)
        => await _treeProvider.ExecuteTreeGroupedAggregateAsync(
            _treeContext, groupFields, aggregations, havingJson: null, cancellationToken: cancellationToken);

    /// <inheritdoc />
    protected override async Task<Aggregation.AggregateResult> ExecuteAggregateBatchCoreAsync(
        IEnumerable<Aggregation.AggregateRequest> requests, CancellationToken cancellationToken)
    {
        var requestList = requests.ToList();
        var result = new Aggregation.AggregateResult();

        using var json = await _treeProvider.ExecuteTreeGroupedAggregateAsync(
            _treeContext, Array.Empty<Grouping.GroupFieldRequest>(), requestList, havingJson: null, cancellationToken: cancellationToken);

        var row = json != null && json.RootElement.GetArrayLength() > 0
            ? json.RootElement[0]
            : (System.Text.Json.JsonElement?)null;

        foreach (var request in requestList)
        {
            object? value = null;
            if (row.HasValue && row.Value.TryGetProperty(request.Alias, out var element))
            {
                value = element.ValueKind switch
                {
                    System.Text.Json.JsonValueKind.Number => element.GetDecimal(),
                    System.Text.Json.JsonValueKind.String => element.GetString(),
                    System.Text.Json.JsonValueKind.True => true,
                    System.Text.Json.JsonValueKind.False => false,
                    _ => null
                };
            }

            result.Values[request.Alias] = value;
        }

        return result;
    }

    /// <inheritdoc />
    protected override async Task<decimal?> ExecuteAggregateCoreAsync(
        string fieldPath, Aggregation.AggregateFunction function, CancellationToken cancellationToken)
    {
        const string alias = "result";
        var batch = await ExecuteAggregateBatchCoreAsync(
            [new Aggregation.AggregateRequest { FieldPath = fieldPath, Function = function, Alias = alias }],
            cancellationToken);

        return batch.Values.TryGetValue(alias, out var value) && value != null
            ? redb.Core.Utils.RedbDecimal.From(value)
            : null;
    }
}
