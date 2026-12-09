using Microsoft.Data.SqlClient;
using redb.Core.Data;

namespace redb.MSSql.Data;

/// <summary>
/// MS SQL Server implementation of IRedbTransaction using SqlTransaction.
/// Connection-scoped: parent connection automatically uses this transaction.
/// </summary>
public class SqlRedbTransaction : IRedbTransaction
{
    private readonly SqlTransaction _transaction;
    private readonly Action _onDispose;
    private bool _completionReported;

    // Reports the outcome once to the callbacks registered for this transaction (cache publication after commit).
    private void Complete(bool committed)
    {
        if (_completionReported) return;
        _completionReported = true;
        redb.Core.Data.TransactionCompletion.Completed(this, committed);
    }
    private bool _disposed;
    
    /// <summary>
    /// Transaction unique identifier.
    /// </summary>
    public Guid TransactionId { get; } = Guid.NewGuid();
    
    /// <summary>
    /// Whether transaction is still active.
    /// </summary>
    public bool IsActive { get; private set; } = true;
    
    /// <summary>
    /// Transaction start time.
    /// </summary>
    public DateTimeOffset StartedAt { get; } = DateTimeOffset.UtcNow;
    
    /// <summary>
    /// Internal SqlTransaction (for command assignment).
    /// </summary>
    internal SqlTransaction SqlTransaction => _transaction;

    /// <summary>
    /// The server ended the transaction while we still hold it open: SqlClient zombies a transaction the server rolled
    /// back (command timeout, deadlock victim 1205, an error that dooms it, a broken connection) and its
    /// <see cref="System.Data.Common.DbTransaction.Connection"/> then reads null. Read only while <see cref="IsActive"/>
    /// is true; after our own Commit or Rollback the driver reads the same, and <see cref="IsActive"/> decides.
    /// </summary>
    private bool EndedByServer => _transaction.Connection is null;

    /// <summary>
    /// Create new transaction wrapper.
    /// </summary>
    /// <param name="transaction">Underlying SqlTransaction.</param>
    /// <param name="onDispose">Callback when transaction is disposed.</param>
    public SqlRedbTransaction(SqlTransaction transaction, Action onDispose)
    {
        _transaction = transaction ?? throw new ArgumentNullException(nameof(transaction));
        _onDispose = onDispose ?? throw new ArgumentNullException(nameof(onDispose));
    }

    /// <summary>
    /// Commit all changes.
    /// </summary>
    public async Task CommitAsync()
    {
        if (!IsActive)
            throw new InvalidOperationException("Transaction is not active. Already committed or rolled back.");

        try
        {
            await _transaction.CommitAsync();
        }
        catch (Exception ex)
        {
            // Commit failed: SqlConnection._currentTransaction may still be set.
            // Try speculative rollback so the connection returns to the pool clean;
            // otherwise the next caller's BeginTransaction fails with
            // "SqlConnection does not support parallel transactions".
            // Console.WriteLine($"[Diag-TX-LIFECYCLE-MSSQL] CommitAsync FAILED: {ex.GetType().Name}: {ex.Message}. Attempting speculative rollback.");
            Complete(committed: false);
            try { await _transaction.RollbackAsync(); }
            catch (Exception rbEx)
            {
                // Console.WriteLine($"[Diag-TX-LIFECYCLE-MSSQL] Speculative rollback after failed commit ALSO FAILED: {rbEx.GetType().Name}: {rbEx.Message}. Pool may receive a dirty SqlConnection (next BeginTransaction will throw 'parallel transactions').");
            }
            IsActive = false;
            _onDispose();
            throw;
        }
        Complete(committed: true);
        IsActive = false;
        // Clear the connection's `_currentTransaction` slot now so commands
        // issued between commit and dispose run against the autocommit
        // connection (Microsoft.Data.SqlClient is more tolerant of
        // cmd.Transaction=closedTx than Microsoft.Data.Sqlite, but the
        // semantics should not depend on driver tolerance).
        _onDispose();
    }

    /// <summary>
    /// Rollback all changes.
    /// </summary>
    public async Task RollbackAsync()
    {
        if (!IsActive)
            throw new InvalidOperationException("Transaction is not active. Already committed or rolled back.");

        Complete(committed: false);

        if (EndedByServer)
        {
            // The server already rolled the transaction back (timeout, deadlock victim, dooming error): the rollback
            // asked for has happened. Our own Commit or Rollback clears IsActive first, so a misuse still throws above.
            IsActive = false;
            _onDispose();
            return;
        }

        try
        {
            await _transaction.RollbackAsync();
        }
        catch (Exception ex)
        {
            // Console.WriteLine($"[Diag-TX-LIFECYCLE-MSSQL] RollbackAsync FAILED: {ex.GetType().Name}: {ex.Message}. Pool may receive a dirty SqlConnection (next BeginTransaction will throw 'parallel transactions').");
            IsActive = false;
            _onDispose();
            throw;
        }
        IsActive = false;
        _onDispose();
    }

    /// <summary>
    /// Dispose transaction.
    /// If still active - rollback automatically. The catch CANNOT throw (Dispose contract); a
    /// connection that reaches the pool with its transaction still open is rolled back by the
    /// SqlClient pool itself, which resets the session before handing the connection out again.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
            return;

        _disposed = true;
        Complete(committed: false);

        // Auto-rollback if still active; nothing to roll back when the server has ended the transaction already
        if (IsActive && EndedByServer)
        {
            IsActive = false;
        }
        else if (IsActive)
        {
            try
            {
                await _transaction.RollbackAsync();
            }
            catch (Exception ex)
            {
                // Console.WriteLine($"[Diag-TX-LIFECYCLE-MSSQL] DisposeAsync auto-rollback FAILED: {ex.GetType().Name}: {ex.Message}. The SqlClient pool rolls the session back before its next hand-out.");
            }
            IsActive = false;
        }

        // Disposing a broken transaction must never block the connection's cleanup callback:
        // _onDispose() clears _currentTransaction on the connection so it can return to the pool.
        // finally guarantees that even if _transaction.DisposeAsync() throws — and the exception
        // is NOT swallowed, it propagates so the fault stays observable.
        try
        {
            await _transaction.DisposeAsync();
        }
        finally
        {
            _onDispose();
        }
    }
}

