using redb.Core.Data;

namespace redb.MSSql.Data;

/// <summary>
/// MS SQL Server implementation of REDB context.
/// Assembles all SQL Server components into single facade.
/// </summary>
public class SqlRedbContext : RedbContextBase
{
    private readonly SqlRedbConnection _connection;
    private readonly SqlKeyGenerator _keyGenerator;
    private readonly SqlBulkOperations _bulkOperations;
    
    /// <summary>
    /// Database connection.
    /// </summary>
    public override IRedbConnection Db => _connection;
    
    /// <summary>
    /// Key generator with caching.
    /// </summary>
    public override IKeyGenerator Keys => _keyGenerator;
    
    /// <summary>
    /// Bulk operations (SqlBulkCopy).
    /// </summary>
    protected override IBulkOperations BulkOperations => _bulkOperations;
    /// <inheritdoc />
    protected override Task<string> QueryRowsAsJsonCoreAsync(string sql, object[] parameters, System.Threading.CancellationToken cancellationToken)
        => _connection.QueryRowsAsJsonAsync(sql, parameters, cancellationToken);
    
    /// <summary>
    /// Connection string (for direct access if needed).
    /// </summary>
    public string ConnectionString { get; }
    
    /// <summary>
    /// Create SQL Server context from connection string.
    /// </summary>
    /// <param name="connectionString">MS SQL Server connection string.</param>
    public SqlRedbContext(string connectionString, bool lazyReferences = false)
    {
        if (string.IsNullOrEmpty(connectionString))
            throw new ArgumentNullException(nameof(connectionString));
        
        ConnectionString = connectionString;
        _connection = new SqlRedbConnection(connectionString, lazyReferences);
        var domain = redb.Core.Models.Configuration.RedbServiceConfiguration.ComputeCacheDomain(connectionString);
        _keyGenerator = new SqlKeyGenerator(connectionString, domain, scopeConnection: () => _connection);
        _bulkOperations = new SqlBulkOperations(_connection) { TimeoutSource = () => BulkInsertTimeout };
    }

    /// <summary>
    /// Dispose context and all components.
    /// </summary>
    public override async ValueTask DisposeAsync()
    {
        await _connection.DisposeAsync();
    }
}

