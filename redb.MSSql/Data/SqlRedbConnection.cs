using Microsoft.Data.SqlClient;
using redb.Core.Data;
using System.Data;
using System.Data.Common;
using System.Reflection;
using System.Text;
using System.Text.Json.Serialization;
using System.Threading;
using System.Transactions;

namespace redb.MSSql.Data;

/// <summary>
/// MS SQL Server implementation of IRedbConnection using Microsoft.Data.SqlClient.
/// Provides pure ADO.NET database access with automatic transaction management.
/// </summary>
public class SqlRedbConnection : IRedbConnection
{
    private readonly string _connectionString;
    // V4 (LAZY Л2): session flag for the JSON builders, applied on every open of this context's connection.
    private readonly bool _lazyReferences;
    // Identity of the database in AmbientConnectionRegistry: every wrapper of one database shares the
    // connection an ambient transaction holds for it.
    private readonly string _databaseKey;
    // This configuration in AmbientConnectionRegistry: the cache domain of the connection string plus the session
    // settings. A connection the transaction already holds for this database is shared only when they match.
    private readonly string _sessionSignature;
    private SqlConnection? _connection;
    private SqlRedbTransaction? _currentTransaction;
    // The current command's hold on the ambient transaction's connection; released with the command.
    private AmbientLease? _ambientLease;
    private bool _disposed;
    public bool IsDisposed => _disposed;

    // Commands and teardown share ONE exclusion (CommandGate, a production report 2026-09-11):
    // this connection holds ONE persistent SqlConnection reused for all commands and is NOT
    // thread-safe. Two concurrent commands fail fast; a command after teardown began is
    // refused with ObjectDisposedException (the lazy loader falls back to a detached scope);
    // DisposeAsync WAITS for the in-flight command instead of closing under it.
    private readonly CommandGate _gate = new(nameof(SqlRedbConnection));
    private CommandScope EnterCommand() => new(this, _gate.Enter());

    /// <summary>
    /// One command: this wrapper's gate and, inside an ambient transaction, the lease on the transaction's
    /// connection taken by <see cref="GetOpenConnectionAsync"/> - both released when the command ends.
    /// </summary>
    private readonly struct CommandScope : IDisposable
    {
        private readonly SqlRedbConnection _owner;
        private readonly CommandGate.Releaser _releaser;

        public CommandScope(SqlRedbConnection owner, CommandGate.Releaser releaser)
        {
            _owner = owner;
            _releaser = releaser;
        }

        public void Dispose()
        {
            var lease = _owner._ambientLease;
            _owner._ambientLease = null;
            try
            {
                lease?.Dispose();
            }
            finally
            {
                _releaser.Dispose();
            }
        }
    }

    /// <summary>
    /// Connection string.
    /// </summary>
    public string ConnectionString => _connectionString;
    
    /// <summary>
    /// Current active transaction.
    /// </summary>
    public IRedbTransaction? CurrentTransaction => _currentTransaction;
    
    /// <summary>
    /// Whether any transaction is active — explicit or ambient TransactionScope.
    /// EF Core pattern: checks both CurrentTransaction and Transaction.Current.
    /// </summary>
    public bool IsInTransaction =>
        (_currentTransaction != null && _currentTransaction.IsActive) ||
        System.Transactions.Transaction.Current != null;

    /// <summary>
    /// Create connection from connection string.
    /// </summary>
    /// <param name="connectionString">MS SQL Server connection string.</param>
    public SqlRedbConnection(string connectionString, bool lazyReferences = false)
    {
        if (string.IsNullOrEmpty(connectionString))
            throw new ArgumentNullException(nameof(connectionString));
        
        _connectionString = connectionString;
        _lazyReferences = lazyReferences;
        _databaseKey = DatabaseKeyOf(connectionString);
        _sessionSignature = redb.Core.Models.Configuration.RedbServiceConfiguration.ComputeCacheDomain(connectionString)
            + $"|lazy_refs={(lazyReferences ? 1 : 0)}";
    }

    /// <summary>Server, database and login: two connection strings reaching the same data share one key.</summary>
    private static string DatabaseKeyOf(string connectionString)
    {
        var builder = new SqlConnectionStringBuilder(connectionString);
        return $"mssql|{builder.DataSource}|{builder.InitialCatalog}|{builder.UserID}|{builder.IntegratedSecurity}";
    }

    // === CONNECTION MANAGEMENT ===

    /// <summary>
    /// Get underlying connection (for bulk operations).
    /// This ensures all operations use the same connection and transaction.
    /// </summary>
    public async Task<DbConnection> GetUnderlyingConnectionAsync(CancellationToken cancellationToken = default)
    {
        // Bulk copy runs between commands: inside an ambient transaction it takes the transaction's
        // connection without holding the gate a command holds.
        if (_currentTransaction is not { IsActive: true } && System.Transactions.Transaction.Current is { } ambient)
        {
            ThrowIfDisposed();
            var entry = await AmbientConnectionRegistry.GetOrOpenAsync(ambient, _databaseKey, _sessionSignature, OpenAmbientAsync, null, cancellationToken);
            return entry.Connection;
        }
        return await GetOpenConnectionAsync(cancellationToken);
    }

    /// <inheritdoc />
    public async Task<RedbConnectionLease> LeaseAsync(CancellationToken cancellationToken = default)
    {
        // One command's hold, as every command of this wrapper takes it: this wrapper's gate, and inside an ambient
        // transaction the lease on the transaction's connection. Both are left when the lease is given back.
        var command = EnterCommand();
        try
        {
            var connection = await GetOpenConnectionAsync(cancellationToken);
            // SqlClient refuses a command without the transaction object on a connection with a local transaction;
            // an enlisted connection (ambient) needs none.
            var transaction = _currentTransaction is { IsActive: true } explicitTransaction
                ? explicitTransaction.SqlTransaction
                : null;
            return new RedbConnectionLease(connection, transaction, command.Dispose);
        }
        catch
        {
            command.Dispose();
            throw;
        }
    }

    private void ThrowIfDisposed()
    {
        // Dispose nulls _connection; without this check a call after Dispose would open a NEW
        // connection on a wrapper whose second Dispose is a no-op, and it would never be closed.
        if (_disposed)
            throw new ObjectDisposedException(nameof(SqlRedbConnection),
                "The scope that owned this connection has ended. Resolve a fresh scoped IRedbService " +
                "instead of reusing one from a finished scope or exchange.");
    }

    private async Task<SqlConnection> GetOpenConnectionAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();

        // Inside an ambient transaction the TRANSACTION holds the connection (AmbientConnectionRegistry):
        // every scope of this database works through it, and a second open connection would make the
        // transaction distributed. An explicit transaction of this wrapper keeps its own connection.
        if (_currentTransaction is not { IsActive: true } && System.Transactions.Transaction.Current is { } ambient)
        {
            _ambientLease ??= await AmbientConnectionRegistry.AcquireAsync(ambient, _databaseKey, _sessionSignature, OpenAmbientAsync, null, cancellationToken);
            return (SqlConnection)_ambientLease.Entry.Connection;
        }

        var wasJustOpened = false;
        if (_connection == null)
        {
            _connection = new SqlConnection(_connectionString);
            await _connection.OpenAsync();
            wasJustOpened = true;
        }
        else if (_connection.State != ConnectionState.Open)
        {
            await _connection.OpenAsync();
            wasJustOpened = true;
        }
        // No speculative ROLLBACK here (plan AMBIENT_TRANSACTION, 2026-09-14): the SqlClient pool resets
        // the session - an open transaction included - before it hands a connection out again, and a
        // ROLLBACK on a connection that just enlisted in a TransactionScope would end that transaction.
        if (wasJustOpened)
            await ApplySessionSettingsAsync(_connection);
        return _connection;
    }

    /// <summary>Opens the connection an ambient transaction holds; opened inside the scope, SqlClient enlists it.</summary>
    private async Task<DbConnection> OpenAmbientAsync(CancellationToken cancellationToken)
    {
        var connection = new SqlConnection(_connectionString);
        try
        {
            await connection.OpenAsync(cancellationToken);
            await ApplySessionSettingsAsync(connection);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    private async Task ApplySessionSettingsAsync(SqlConnection connection)
    {
        if (!_lazyReferences)
            return;
        // V4 (LAZY L2): the session flag dbo.build_field_json reads via SESSION_CONTEXT.
        using var lazyCmd = connection.CreateCommand();
        lazyCmd.CommandText = "EXEC sp_set_session_context @key = N'redb.lazy_refs', @value = 1";
        await lazyCmd.ExecuteNonQueryAsync();
    }
    
    /// <summary>
    /// Create SqlCommand with parameter conversion from PostgreSQL $1,$2 to @p0,@p1 format.
    /// </summary>
    private SqlCommand CreateCommand(SqlConnection connection, string sql, object[] parameters)
    {
        // Convert PostgreSQL positional parameters ($1, $2) to MSSQL named parameters (@p0, @p1)
        var convertedSql = ConvertParameters(sql, parameters.Length);
        
        var cmd = new SqlCommand(convertedSql, connection);
        
        // Set transaction if active
        if (_currentTransaction != null)
        {
            cmd.Transaction = _currentTransaction.SqlTransaction;
        }
        
        // Add named parameters
        for (int i = 0; i < parameters.Length; i++)
        {
            var param = parameters[i];
            if (param is SqlParameter typed)
            {
                // Declared by the caller (type and size), so the statement's parameter list - and with it its cached
                // plan - does not change with the values. A copy: a parameter belongs to one command only.
                var copy = (SqlParameter)((ICloneable)typed).Clone();
                copy.ParameterName = $"@p{i}";
                cmd.Parameters.Add(copy);
                continue;
            }
            var sqlParam = new SqlParameter($"@p{i}", param ?? DBNull.Value);
            
            if (param == null)
            {
                sqlParam.Value = DBNull.Value;
            }
            else if (param is DateTimeOffset dto)
            {
                sqlParam.Value = dto;
                sqlParam.SqlDbType = SqlDbType.DateTimeOffset;
            }
            else if (param is byte[] bytes)
            {
                sqlParam.Value = bytes;
                sqlParam.SqlDbType = SqlDbType.VarBinary;
            }
            else if (param is long[] longArray)
            {
                // MSSQL doesn't support array parameters natively
                // Use comma-separated string for use with STRING_SPLIT
                sqlParam.Value = string.Join(",", longArray);
                sqlParam.SqlDbType = SqlDbType.NVarChar;
            }
            else if (param is int[] intArray)
            {
                sqlParam.Value = string.Join(",", intArray);
                sqlParam.SqlDbType = SqlDbType.NVarChar;
            }
            else if (param is string[] stringArray)
            {
                sqlParam.Value = string.Join(",", stringArray);
                sqlParam.SqlDbType = SqlDbType.NVarChar;
            }
            
            cmd.Parameters.Add(sqlParam);
        }
        
        return cmd;
    }
    
    /// <summary>
    /// Convert PostgreSQL $1, $2 parameters to MSSQL @p0, @p1 format.
    /// </summary>
    private static string ConvertParameters(string sql, int paramCount)
    {
        var result = sql;
        
        // Replace in reverse order to avoid index shifting ($10 before $1)
        for (int i = paramCount; i >= 1; i--)
        {
            result = result.Replace($"${i}", $"@p{i - 1}");
        }
        
        return result;
    }

    // ===== async reads =====

    /// <summary>
    /// The behaviour of every async read. A default reader makes ReadAsync buffer the whole row, and SqlClient (7.1.1
    /// measured, its compatibility switch on or off) parses the received packets of that row again on every new packet:
    /// a (max) value of 10 MB took 1.6 s and one of 50 MB 39 s. With SequentialAccess ReadAsync stops at the row, and
    /// the synchronous IsDBNull / GetValue / GetString after it read the value linearly (40 / 162 ms). The rule of the
    /// mode holds for every helper: the columns of a row are read in ascending order, each once, IsDBNull first.
    /// </summary>
    private const CommandBehavior SequentialRead = CommandBehavior.SequentialAccess;

    // ===== cancellation normalization (s3.1) =====

    /// <summary>
    /// SqlClient does not reliably surface an attention-based cancel as
    /// OperationCanceledException: a token tearing down WAITFOR or a long command often
    /// comes back as SqlException ("A severe error occurred..." / "Operation cancelled by
    /// user"). The contract says cancellation has exactly one shape - normalize here.
    /// </summary>
    private static async Task<T> NormalizeCancelAsync<T>(Func<Task<T>> run, CancellationToken cancellationToken)
    {
        try { return await run(); }
        catch (Microsoft.Data.SqlClient.SqlException ex) when (cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException("The command was canceled.", ex, cancellationToken);
        }
    }

    // ===== orphan transaction hygiene =====

    private const string OrphanRollbackFailureKey = "redb.OrphanTransactionRollbackFailure";

    /// <summary>
    /// A command that failed or was cancelled can leave behind a transaction its own SQL text opened:
    /// BEGIN TRANSACTION without SET XACT_ABORT ON survives an error outside TRY/CATCH, and a client
    /// cancel or command timeout bypasses CATCH altogether. This wrapper does not own that transaction,
    /// so nothing would ever end it: every later statement of the scope would run inside it and be
    /// rolled back with it when the pooled session is reset - a save reporting success, its row gone.
    /// It is rolled back here before the failure leaves, unless a transaction of this wrapper or an
    /// ambient one owns the session (its owner ends it). The original exception always propagates; a
    /// rollback that fails as well is attached to it instead of replacing it.
    /// </summary>
    private async Task RollbackOrphanTransactionAsync(SqlConnection conn, Exception failure)
    {
        if (_currentTransaction is { IsActive: true } || System.Transactions.Transaction.Current != null
            || conn.State != ConnectionState.Open)
            return;
        try
        {
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = "IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION";
            // The failure may be the caller's own cancellation - the rollback must land regardless.
            await cmd.ExecuteNonQueryAsync(CancellationToken.None);
        }
        catch (Exception rollbackFailure)
        {
            failure.Data[OrphanRollbackFailureKey] = rollbackFailure.Message;
        }
    }

    /// <summary>Synchronous twin of <see cref="RollbackOrphanTransactionAsync"/>.</summary>
    private void RollbackOrphanTransaction(SqlConnection conn, Exception failure)
    {
        if (_currentTransaction is { IsActive: true } || System.Transactions.Transaction.Current != null
            || conn.State != ConnectionState.Open)
            return;
        try
        {
            using var cmd = conn.CreateCommand();
            cmd.CommandText = "IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION";
            cmd.ExecuteNonQuery();
        }
        catch (Exception rollbackFailure)
        {
            failure.Data[OrphanRollbackFailureKey] = rollbackFailure.Message;
        }
    }

    public Task<List<T>> QueryAsync<T>(string sql, params object[] parameters) where T : new()
        => QueryAsync<T>(sql, parameters, CancellationToken.None);

    /// <inheritdoc />
    public async Task<List<T>> QueryAsync<T>(string sql, object[] parameters, CancellationToken cancellationToken) where T : new()
    {
        using var _guard = EnterCommand();
        var conn = await GetOpenConnectionAsync(cancellationToken);
        try
        {
            return await QueryCoreAsync<T>(conn, sql, parameters, cancellationToken);
        }
        catch (Exception ex)
        {
            await RollbackOrphanTransactionAsync(conn, ex);
            throw;
        }
    }

    /// <summary>
    /// One batch, read result set by result set: the first maps to <typeparamref name="T1"/>, the second, when the batch
    /// returns one, to <typeparamref name="T2"/>. For statements whose results belong together and should cost one round
    /// trip (a list page and the structure hash of its scheme).
    /// </summary>
    internal Task<(List<T1> First, List<T2> Second)> QueryResultSetsAsync<T1, T2>(
        string sql, object[] parameters, CancellationToken cancellationToken)
        where T1 : new() where T2 : new()
        // One command, one span, as the context gives every query (RedbContextBase).
        => redb.Core.Diagnostics.RedbTelemetry.Enabled
            ? redb.Core.Diagnostics.RedbTelemetry.RunAsync(redb.Core.Diagnostics.RedbTelemetry.Query,
                () => QueryResultSetsCoreAsync<T1, T2>(sql, parameters, cancellationToken))
            : QueryResultSetsCoreAsync<T1, T2>(sql, parameters, cancellationToken);

    private async Task<(List<T1> First, List<T2> Second)> QueryResultSetsCoreAsync<T1, T2>(
        string sql, object[] parameters, CancellationToken cancellationToken)
        where T1 : new() where T2 : new()
    {
        using var _guard = EnterCommand();
        var conn = await GetOpenConnectionAsync(cancellationToken);
        try
        {
            await using var cmd = CreateCommand(conn, sql, parameters);
            await using var reader = await NormalizeCancelAsync(() => cmd.ExecuteReaderAsync(SequentialRead, cancellationToken), cancellationToken);
            var first = await ReadSetAsync<T1>(reader, cancellationToken);
            var second = await reader.NextResultAsync(cancellationToken) ? await ReadSetAsync<T2>(reader, cancellationToken) : new List<T2>();
            return (first, second);
        }
        catch (Exception ex)
        {
            await RollbackOrphanTransactionAsync(conn, ex);
            throw;
        }
    }

    private static async Task<List<T>> ReadSetAsync<T>(SqlDataReader reader, CancellationToken cancellationToken) where T : new()
    {
        var results = new List<T>();
        var mapper = new SqlRowMapper<T>();
        while (await reader.ReadAsync(cancellationToken))
            results.Add(mapper.MapRow(reader));
        return results;
    }

    private async Task<List<T>> QueryCoreAsync<T>(SqlConnection conn, string sql, object[] parameters, CancellationToken cancellationToken) where T : new()
    {
        await using var cmd = CreateCommand(conn, sql, parameters);
        await using var reader = await NormalizeCancelAsync(() => cmd.ExecuteReaderAsync(SequentialRead, cancellationToken), cancellationToken);
        
        var results = new List<T>();
        var mapper = new SqlRowMapper<T>();
        
        while (await reader.ReadAsync(cancellationToken))
        {
            results.Add(mapper.MapRow(reader));
        }
        
        return results;
    }
    
    /// <summary>
    /// Execute SQL query and return first result.
    /// MSSQL FOR JSON may split large results into multiple rows (~2033 chars each).
    /// This method concatenates all rows for 'result' column before mapping.
    /// </summary>
    public Task<T?> QueryFirstOrDefaultAsync<T>(string sql, params object[] parameters) where T : class, new()
        => QueryFirstOrDefaultAsync<T>(sql, parameters, CancellationToken.None);

    /// <inheritdoc />
    public async Task<T?> QueryFirstOrDefaultAsync<T>(string sql, object[] parameters, CancellationToken cancellationToken) where T : class, new()
    {
        using var _guard = EnterCommand();
        var conn = await GetOpenConnectionAsync(cancellationToken);
        try
        {
            return await QueryFirstOrDefaultCoreAsync<T>(conn, sql, parameters, cancellationToken);
        }
        catch (Exception ex)
        {
            await RollbackOrphanTransactionAsync(conn, ex);
            throw;
        }
    }

    private async Task<T?> QueryFirstOrDefaultCoreAsync<T>(SqlConnection conn, string sql, object[] parameters, CancellationToken cancellationToken) where T : class, new()
    {
        await using var cmd = CreateCommand(conn, sql, parameters);
        await using var reader = await NormalizeCancelAsync(() => cmd.ExecuteReaderAsync(SequentialRead, cancellationToken), cancellationToken);
        
        // Check if this is a single 'result' column (FOR JSON output OR scalar aggregate)
        if (reader.FieldCount == 1)
        {
            var columnName = reader.GetName(0);
            
            // FOR JSON typically returns unnamed column or starts with JSON_
            if (columnName.StartsWith("JSON_") || string.IsNullOrEmpty(columnName))
            {
                // Concatenate all rows for JSON result
                var jsonBuilder = new StringBuilder();
                while (await reader.ReadAsync(cancellationToken))
                {
                    if (!reader.IsDBNull(0))
                    {
                        jsonBuilder.Append(reader.GetString(0));
                    }
                }
                
                if (jsonBuilder.Length == 0)
                {
                    return null;
                }
                
                // Create result object with 'result' property
                var resultType = typeof(T);
                var resultProp = resultType.GetProperty("result", BindingFlags.Public | BindingFlags.Instance | BindingFlags.IgnoreCase);
                
                if (resultProp != null && resultProp.PropertyType == typeof(string))
                {
                    var obj = new T();
                    resultProp.SetValue(obj, jsonBuilder.ToString());
                    return obj;
                }
            }
            // For scalar aggregation results (column named 'result' with numeric type)
            else if (columnName == "result")
            {
                if (await reader.ReadAsync(cancellationToken))
                {
                    if (reader.IsDBNull(0))
                        return null;
                    
                    var resultType = typeof(T);
                    var resultProp = resultType.GetProperty("result", BindingFlags.Public | BindingFlags.Instance | BindingFlags.IgnoreCase);
                    
                    if (resultProp != null)
                    {
                        var obj = new T();
                        var value = reader.GetValue(0);
                        var targetType = Nullable.GetUnderlyingType(resultProp.PropertyType) ?? resultProp.PropertyType;
                        var convertedValue = redb.Core.Utils.RedbDecimal.ChangeType(value, targetType);
                        resultProp.SetValue(obj, convertedValue);
                        return obj;
                    }
                }
                return null;
            }
        }
        
        // Standard row mapping for non-JSON results
        if (await reader.ReadAsync(cancellationToken))
        {
            var mapper = new SqlRowMapper<T>();
            return mapper.MapRow(reader);
        }
        
        return null;
    }
    
    /// <summary>
    /// Execute SQL query and return scalar value.
    /// </summary>
    public Task<T?> ExecuteScalarAsync<T>(string sql, params object[] parameters)
        => ExecuteScalarAsync<T>(sql, parameters, CancellationToken.None);

    /// <inheritdoc />
    public async Task<T?> ExecuteScalarAsync<T>(string sql, object[] parameters, CancellationToken cancellationToken)
    {
        using var _guard = EnterCommand();
        var conn = await GetOpenConnectionAsync(cancellationToken);
        try
        {
            return await ExecuteScalarCoreAsync<T>(conn, sql, parameters, cancellationToken);
        }
        catch (Exception ex)
        {
            await RollbackOrphanTransactionAsync(conn, ex);
            throw;
        }
    }

    private async Task<T?> ExecuteScalarCoreAsync<T>(SqlConnection conn, string sql, object[] parameters, CancellationToken cancellationToken)
    {
        await using var cmd = CreateCommand(conn, sql, parameters);
        if (typeof(T) != typeof(string))
        {
            var result = await NormalizeCancelAsync(() => cmd.ExecuteScalarAsync(cancellationToken), cancellationToken);
            return CoerceScalar<T>(result);
        }

        // A string scalar may be one nvarchar(max) value of megabytes (the JSON of a grouping or a window), which
        // ExecuteScalarAsync buffers as a row (SequentialRead). GetValue keeps the conversion of a non-text column.
        await using var reader = await NormalizeCancelAsync(() => cmd.ExecuteReaderAsync(SequentialRead, cancellationToken), cancellationToken);
        if (!await reader.ReadAsync(cancellationToken) || reader.IsDBNull(0))
            return default;
        return CoerceScalar<T>(reader.GetValue(0));
    }

    private static T? CoerceScalar<T>(object? result)
    {
        if (result == null || result == DBNull.Value)
            return default;

        // Handle nullable types
        var targetType = Nullable.GetUnderlyingType(typeof(T)) ?? typeof(T);

        // Direct cast if types match
        if (result.GetType() == targetType || targetType.IsAssignableFrom(result.GetType()))
        {
            return (T)result;
        }

        // Convert for numeric types etc.
        return (T)redb.Core.Utils.RedbDecimal.ChangeType(result, targetType);
    }

    // === SYNCHRONOUS COUNTERPARTS (thread-pool-free lazy path) ===
    // The sync getter of RedbListItem.Object runs the whole load on the calling thread; these are
    // true sync ADO calls - no thread-pool continuation anywhere, so a saturated pool cannot slow
    // or deadlock them. Same command shape, session flag and pool-poisoning guard as the async
    // twins above.

    private SqlConnection GetOpenConnection()
    {
        ThrowIfDisposed();

        // Same ambient-transaction rule as the async twin.
        if (_currentTransaction is not { IsActive: true } && System.Transactions.Transaction.Current is { } ambient)
        {
            _ambientLease ??= AmbientConnectionRegistry.Acquire(ambient, _databaseKey, _sessionSignature, OpenAmbient, null);
            return (SqlConnection)_ambientLease.Entry.Connection;
        }

        var wasJustOpened = false;
        if (_connection == null)
        {
            _connection = new SqlConnection(_connectionString);
            _connection.Open();
            wasJustOpened = true;
        }
        else if (_connection.State != ConnectionState.Open)
        {
            _connection.Open();
            wasJustOpened = true;
        }
        if (wasJustOpened)
            ApplySessionSettings(_connection);
        return _connection;
    }

    /// <summary>Synchronous <see cref="OpenAmbientAsync"/>.</summary>
    private DbConnection OpenAmbient()
    {
        var connection = new SqlConnection(_connectionString);
        try
        {
            connection.Open();
            ApplySessionSettings(connection);
            return connection;
        }
        catch
        {
            connection.Dispose();
            throw;
        }
    }

    private void ApplySessionSettings(SqlConnection connection)
    {
        if (!_lazyReferences)
            return;
        using var lazyCmd = connection.CreateCommand();
        lazyCmd.CommandText = "EXEC sp_set_session_context @key = N'redb.lazy_refs', @value = 1";
        lazyCmd.ExecuteNonQuery();
    }

    /// <inheritdoc />
    public T? QueryFirstOrDefault<T>(string sql, params object[] parameters) where T : class, new()
    {
        using var _guard = EnterCommand();
        var conn = GetOpenConnection();
        try
        {
            return QueryFirstOrDefaultCore<T>(conn, sql, parameters);
        }
        catch (Exception ex)
        {
            RollbackOrphanTransaction(conn, ex);
            throw;
        }
    }

    private T? QueryFirstOrDefaultCore<T>(SqlConnection conn, string sql, object[] parameters) where T : class, new()
    {
        using var cmd = CreateCommand(conn, sql, parameters);
        using var reader = cmd.ExecuteReader();
        return reader.Read() ? new SqlRowMapper<T>().MapRow(reader) : null;
    }

    /// <inheritdoc />
    public List<T> Query<T>(string sql, params object[] parameters) where T : new()
    {
        using var _guard = EnterCommand();
        var conn = GetOpenConnection();
        try
        {
            return QueryCore<T>(conn, sql, parameters);
        }
        catch (Exception ex)
        {
            RollbackOrphanTransaction(conn, ex);
            throw;
        }
    }

    private List<T> QueryCore<T>(SqlConnection conn, string sql, object[] parameters) where T : new()
    {
        using var cmd = CreateCommand(conn, sql, parameters);
        using var reader = cmd.ExecuteReader();

        var results = new List<T>();
        var mapper = new SqlRowMapper<T>();
        while (reader.Read())
            results.Add(mapper.MapRow(reader));
        return results;
    }

    /// <inheritdoc />
    public int Execute(string sql, params object[] parameters)
    {
        using var _guard = EnterCommand();
        var conn = GetOpenConnection();
        try
        {
            using var cmd = CreateCommand(conn, sql, parameters);
            return cmd.ExecuteNonQuery();
        }
        catch (Exception ex)
        {
            RollbackOrphanTransaction(conn, ex);
            throw;
        }
    }

    /// <inheritdoc />
    public T? ExecuteScalar<T>(string sql, params object[] parameters)
    {
        using var _guard = EnterCommand();
        var conn = GetOpenConnection();
        try
        {
            return ExecuteScalarCore<T>(conn, sql, parameters);
        }
        catch (Exception ex)
        {
            RollbackOrphanTransaction(conn, ex);
            throw;
        }
    }

    private T? ExecuteScalarCore<T>(SqlConnection conn, string sql, object[] parameters)
    {
        using var cmd = CreateCommand(conn, sql, parameters);
        return CoerceScalar<T>(cmd.ExecuteScalar());
    }

    /// <inheritdoc />
    public string? ExecuteJson(string sql, params object[] parameters)
    {
        using var _guard = EnterCommand();
        var conn = GetOpenConnection();
        try
        {
            return ExecuteJsonCore(conn, sql, parameters);
        }
        catch (Exception ex)
        {
            RollbackOrphanTransaction(conn, ex);
            throw;
        }
    }

    private string? ExecuteJsonCore(SqlConnection conn, string sql, object[] parameters)
    {
        using var cmd = CreateCommand(conn, sql, parameters);
        var result = cmd.ExecuteScalar();
        return result == null || result == DBNull.Value ? null : result.ToString();
    }
    
    /// <summary>
    /// Execute SQL command (INSERT, UPDATE, DELETE).
    /// </summary>
    public Task<int> ExecuteAsync(string sql, params object[] parameters)
        => ExecuteAsync(sql, parameters, CancellationToken.None);

    /// <inheritdoc />
    public async Task<int> ExecuteAsync(string sql, object[] parameters, CancellationToken cancellationToken)
    {
        using var _guard = EnterCommand();
        var conn = await GetOpenConnectionAsync(cancellationToken);
        try
        {
            return await ExecuteCoreAsync(conn, sql, parameters, cancellationToken);
        }
        catch (Exception ex)
        {
            await RollbackOrphanTransactionAsync(conn, ex);
            throw;
        }
    }

    private async Task<int> ExecuteCoreAsync(SqlConnection conn, string sql, object[] parameters, CancellationToken cancellationToken)
    {
        await using var cmd = CreateCommand(conn, sql, parameters);
        return await NormalizeCancelAsync(() => cmd.ExecuteNonQueryAsync(cancellationToken), cancellationToken);
    }
    
    /// <summary>
    /// Execute SQL query and return list of scalar values (first column only).
    /// Use for simple queries like SELECT _id FROM ... that return single column.
    /// </summary>
    public Task<List<T>> QueryScalarListAsync<T>(string sql, params object[] parameters)
        => QueryScalarListAsync<T>(sql, parameters, CancellationToken.None);

    /// <inheritdoc />
    public async Task<List<T>> QueryScalarListAsync<T>(string sql, object[] parameters, CancellationToken cancellationToken)
    {
        using var _guard = EnterCommand();
        var conn = await GetOpenConnectionAsync(cancellationToken);
        try
        {
            return await QueryScalarListCoreAsync<T>(conn, sql, parameters, cancellationToken);
        }
        catch (Exception ex)
        {
            await RollbackOrphanTransactionAsync(conn, ex);
            throw;
        }
    }

    private async Task<List<T>> QueryScalarListCoreAsync<T>(SqlConnection conn, string sql, object[] parameters, CancellationToken cancellationToken)
    {
        await using var cmd = CreateCommand(conn, sql, parameters);
        await using var reader = await NormalizeCancelAsync(() => cmd.ExecuteReaderAsync(SequentialRead, cancellationToken), cancellationToken);
        
        var results = new List<T>();
        var targetType = Nullable.GetUnderlyingType(typeof(T)) ?? typeof(T);
        
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.IsDBNull(0))
            {
                results.Add(default!);
            }
            else
            {
                var value = reader.GetValue(0);
                results.Add((T)redb.Core.Utils.RedbDecimal.ChangeType(value, targetType));
            }
        }
        
        return results;
    }

    // === TRANSACTION METHODS ===
    
    /// <summary>
    /// Begin new transaction.
    /// </summary>
    public async Task<IRedbTransaction> BeginTransactionAsync(System.Data.IsolationLevel? isolationLevel = null, CancellationToken cancellationToken = default)
    {
        if (_currentTransaction != null && _currentTransaction.IsActive)
            throw new InvalidOperationException("Transaction already active. Commit or rollback first.");
        
        if (System.Transactions.Transaction.Current != null)
            throw new InvalidOperationException(
                "Ambient TransactionScope detected. Cannot create explicit transaction inside TransactionScope. " +
                "Use ExecuteAtomicAsync() which respects ambient transactions.");
        
        using var _guard = EnterCommand();
        var conn = await GetOpenConnectionAsync(cancellationToken);
        var sqlTx = (SqlTransaction)(isolationLevel.HasValue
            ? await conn.BeginTransactionAsync(isolationLevel.Value)   // BR-1: the requested level
            : await conn.BeginTransactionAsync());                     // the provider default, as always
        _currentTransaction = new SqlRedbTransaction(sqlTx, () => _currentTransaction = null);
        return _currentTransaction;
    }

    // === ATOMIC OPERATIONS ===
    
    /// <summary>
    /// Atomic execution under an explicit isolation level (BR-1). An active or ambient transaction
    /// wins: operations join it and its level is NOT changed.
    /// </summary>
    public async Task ExecuteAtomicAsync(System.Data.IsolationLevel isolationLevel, Func<Task> operations, CancellationToken cancellationToken = default)
    {

    
        if (IsInTransaction)

    
        {

    
            await operations();

    
            return;

    
        }


    
        await using var tx = await BeginTransactionAsync(isolationLevel, cancellationToken);

    
        try

    
        {

    
            await operations();

    
            await tx.CommitAsync();

    
        }

    
        catch (Exception failure)

    
        {

    
            await redb.Core.Data.RollbackAfterFailure.RollbackAsync(tx, failure);

    
            throw;

    
        }

    
    }


    
    /// <summary>Result-returning form of the isolation-level overload (BR-1).</summary>
    public async Task<T> ExecuteAtomicAsync<T>(System.Data.IsolationLevel isolationLevel, Func<Task<T>> operations, CancellationToken cancellationToken = default)

    
    {

    
        if (IsInTransaction)

    
            return await operations();


    
        await using var tx = await BeginTransactionAsync(isolationLevel, cancellationToken);

    
        try

    
        {

    
            var result = await operations();

    
            await tx.CommitAsync();

    
            return result;

    
        }

    
        catch (Exception failure)

    
        {

    
            await redb.Core.Data.RollbackAfterFailure.RollbackAsync(tx, failure);

    
            throw;

    
        }

    
    }


    
    /// <summary>
    /// Execute operations atomically (SaveChanges replacement).
    /// </summary>
    public async Task ExecuteAtomicAsync(Func<Task> operations, CancellationToken cancellationToken = default)
    {
        // EF pattern: if any transaction active (explicit or ambient TransactionScope) — just execute
        if (IsInTransaction)
        {
            await operations();
            return;
        }
        
        // Otherwise create auto-transaction
        await using var tx = await BeginTransactionAsync(cancellationToken: cancellationToken);
        try
        {
            await operations();
            await tx.CommitAsync();
        }
        catch (Exception failure)
        {
            await redb.Core.Data.RollbackAfterFailure.RollbackAsync(tx, failure);
            throw;
        }
    }
    
    /// <summary>
    /// Execute operations atomically and return result.
    /// </summary>
    public async Task<T> ExecuteAtomicAsync<T>(Func<Task<T>> operations, CancellationToken cancellationToken = default)
    {
        // EF pattern: if any transaction active (explicit or ambient TransactionScope) — just execute
        if (IsInTransaction)
        {
            return await operations();
        }
        
        await using var tx = await BeginTransactionAsync(cancellationToken: cancellationToken);
        try
        {
            var result = await operations();
            await tx.CommitAsync();
            return result;
        }
        catch (Exception failure)
        {
            await redb.Core.Data.RollbackAfterFailure.RollbackAsync(tx, failure);
            throw;
        }
    }

    // === JSON METHODS ===
    
    /// <summary>
    /// Execute SQL returning JSON (for MSSQL functions returning JSON).
    /// </summary>
    public Task<string?> ExecuteJsonAsync(string sql, params object[] parameters)
        => ExecuteJsonAsync(sql, parameters, CancellationToken.None);

    /// <inheritdoc />
    public async Task<string?> ExecuteJsonAsync(string sql, object[] parameters, CancellationToken cancellationToken)
    {
        using var _guard = EnterCommand();
        var conn = await GetOpenConnectionAsync(cancellationToken);
        try
        {
            return await ExecuteJsonCoreAsync(conn, sql, parameters, cancellationToken);
        }
        catch (Exception ex)
        {
            await RollbackOrphanTransactionAsync(conn, ex);
            throw;
        }
    }

    private async Task<string?> ExecuteJsonCoreAsync(SqlConnection conn, string sql, object[] parameters, CancellationToken cancellationToken)
    {
        await using var cmd = CreateCommand(conn, sql, parameters);
        await using var reader = await NormalizeCancelAsync(() => cmd.ExecuteReaderAsync(SequentialRead, cancellationToken), cancellationToken);
        
        // MSSQL FOR JSON may split result across multiple rows
        var sb = new StringBuilder();
        while (await reader.ReadAsync(cancellationToken))
        {
            if (!reader.IsDBNull(0))
            {
                sb.Append(reader.GetString(0));
            }
        }
        
        var result = sb.ToString();
        return string.IsNullOrEmpty(result) ? null : result;
    }
    
    /// <summary>
    /// Execute SQL returning multiple JSON rows.
    /// </summary>
    public Task<List<string>> ExecuteJsonListAsync(string sql, params object[] parameters)
        => ExecuteJsonListAsync(sql, parameters, CancellationToken.None);

    /// <inheritdoc />
    public async Task<List<string>> ExecuteJsonListAsync(string sql, object[] parameters, CancellationToken cancellationToken)
    {
        using var _guard = EnterCommand();
        var conn = await GetOpenConnectionAsync(cancellationToken);
        try
        {
            return await ExecuteJsonListCoreAsync(conn, sql, parameters, cancellationToken);
        }
        catch (Exception ex)
        {
            await RollbackOrphanTransactionAsync(conn, ex);
            throw;
        }
    }

    private async Task<List<string>> ExecuteJsonListCoreAsync(SqlConnection conn, string sql, object[] parameters, CancellationToken cancellationToken)
    {
        await using var cmd = CreateCommand(conn, sql, parameters);
        await using var reader = await NormalizeCancelAsync(() => cmd.ExecuteReaderAsync(SequentialRead, cancellationToken), cancellationToken);
        
        var results = new List<string>();
        while (await reader.ReadAsync(cancellationToken))
        {
            // Skip NULL values (e.g. get_object_json returns NULL for deleted objects)
            if (reader.IsDBNull(0))
                continue;
                
            var json = reader.GetString(0);
            if (!string.IsNullOrEmpty(json))
                results.Add(json);
        }
        
        return results;
    }

    /// <summary>
    /// Execute SQL and serialize the result rows to a JSON array string in C# (column names from the reader),
    /// NULL values included; "[]" when there are no rows. Behind RedbContextBase.QueryRowsAsJsonAsync.
    /// </summary>
    public async Task<string> QueryRowsAsJsonAsync(string sql, object[] parameters, CancellationToken cancellationToken)
    {
        using var _guard = EnterCommand();
        var conn = await GetOpenConnectionAsync(cancellationToken);
        try
        {
            await using var cmd = CreateCommand(conn, sql, parameters);
            await using var reader = await NormalizeCancelAsync(() => cmd.ExecuteReaderAsync(SequentialRead, cancellationToken), cancellationToken);
            var rows = new List<Dictionary<string, object?>>();
            while (await reader.ReadAsync(cancellationToken))
            {
                var row = new Dictionary<string, object?>(reader.FieldCount);
                for (int i = 0; i < reader.FieldCount; i++)
                    row[reader.GetName(i)] = reader.IsDBNull(i) ? null : reader.GetValue(i);
                rows.Add(row);
            }
            return System.Text.Json.JsonSerializer.Serialize(rows);
        }
        catch (Exception ex)
        {
            await RollbackOrphanTransactionAsync(conn, ex);
            throw;
        }
    }

    // === DISPOSE ===
    
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
            return;

        _disposed = true;

        // Teardown takes the SAME exclusion as commands: wait for the in-flight one (new
        // entrants bounce with ObjectDisposedException the moment the gate flag is set). The
        // budget follows the connection's own Command Timeout. Unlike Npgsql/Sqlite,
        // SqlConnection exposes no command-timeout property on the live object - the
        // connection-string keyword (applied by the driver to every command) is the source.
        int commandTimeout;
        try { commandTimeout = new Microsoft.Data.SqlClient.SqlConnectionStringBuilder(_connectionString).CommandTimeout; }
        catch { commandTimeout = 0; }
        await _gate.DisposeAndWaitAsync(CommandGate.BudgetFrom(commandTimeout));
        
        // The physical connection MUST return to the pool even if disposing a broken transaction
        // throws (e.g. after a mid-query failure): finally guarantees the return, and the exception
        // is NOT swallowed — it propagates so the fault stays observable. The route's ReleaseScopes
        // loop is throw-resilient, so a propagated dispose fault won't strand sibling scopes.
        try
        {
            if (_currentTransaction != null)
                await _currentTransaction.DisposeAsync();
        }
        finally
        {
            _currentTransaction = null;
            var conn = _connection;
            _connection = null;
            if (conn != null)
                await conn.DisposeAsync();
        }
    }

    /// <summary>
    /// Synchronous dispose for DI container compatibility.
    /// </summary>
    public void Dispose()
    {
        if (_disposed)
            return;

        _disposed = true;

        try
        {
            _currentTransaction?.DisposeAsync().AsTask().GetAwaiter().GetResult();
        }
        finally
        {
            _currentTransaction = null;
            var conn = _connection;
            _connection = null;
            conn?.Dispose();
        }
    }
}

/// <summary>
/// Row mapper for converting SqlDataReader to objects.
/// Supports multiple column name formats:
/// - MSSQL table columns: _id, _name, _id_scheme
/// - JSON output: id, name, id_scheme  
/// - PascalCase: Id, Name, IdScheme
/// </summary>
/// <typeparam name="T">Target type.</typeparam>
internal class SqlRowMapper<T> where T : new()
{
    // Bound on the first row: one mapper reads one result set, whose columns do not change between rows.
    private RedbRowMapping<T>.Slot?[]? _slots;

    /// <summary>
    /// Map current row to object instance.
    /// </summary>
    public T MapRow(SqlDataReader reader)
    {
        var obj = new T();
        var slots = _slots ??= RedbRowMapping<T>.Bind(reader);

        for (int i = 0; i < slots.Length; i++)
        {
            var slot = slots[i];
            if (slot == null)
                continue;

            var value = reader.IsDBNull(i) ? null : reader.GetValue(i);

            if (value != null)
            {
                try
                {
                    var targetType = slot.TargetType;

                    // Special handling for DateTimeOffset
                    if (targetType == typeof(DateTimeOffset))
                    {
                        if (value is DateTime dt)
                        {
                            slot.Assign(obj, new DateTimeOffset(dt, TimeSpan.Zero));
                        }
                        else if (value is DateTimeOffset dto)
                        {
                            slot.Assign(obj, dto);
                        }
                        continue;
                    }

                    // Special handling for Guid
                    if (targetType == typeof(Guid) && value is Guid guid)
                    {
                        slot.Assign(obj, guid);
                        continue;
                    }

                    // A value already of the target type: Convert.ChangeType would return it unchanged.
                    var convertedValue = value.GetType() == targetType ? value : redb.Core.Utils.RedbDecimal.ChangeType(value, targetType);
                    slot.Assign(obj, convertedValue);
                }
                catch
                {
                    // Try direct assignment
                    try
                    {
                        slot.Property.SetValue(obj, value);
                    }
                    catch
                    {
                        // Skip if cannot convert
                    }
                }
            }
        }

        return obj;
    }
}

