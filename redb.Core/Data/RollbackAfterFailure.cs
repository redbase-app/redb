using System;
using System.Threading.Tasks;

namespace redb.Core.Data
{
    /// <summary>
    /// Rolls back a transaction after the work in it failed, without letting a failed rollback replace the failure.
    /// <para>
    /// SQL Server ends the transaction itself on a command timeout, on a deadlock victim (1205) and on any error that
    /// dooms it; the client's rollback then throws "This SqlTransaction has completed". Rethrown from the catch, that
    /// error hid the SqlException the caller needs: its message, its Number and the deadlock retry that looks for 1205.
    /// The rollback error is kept on the original exception under <see cref="DataKey"/>.
    /// </para>
    /// </summary>
    internal static class RollbackAfterFailure
    {
        /// <summary>Key in <see cref="Exception.Data"/> of the original exception that holds the rollback error.</summary>
        internal const string DataKey = "redb:RollbackFailure";

        /// <summary>
        /// Rolls <paramref name="transaction"/> back; an exception of the rollback is attached to
        /// <paramref name="original"/> and swallowed, so the caller rethrows the original as it was.
        /// </summary>
        internal static async Task RollbackAsync(IRedbTransaction transaction, Exception original)
        {
            try
            {
                await transaction.RollbackAsync();
            }
            catch (Exception rollbackFailure)
            {
                try { original.Data[DataKey] = rollbackFailure; }
                catch (Exception) { /* an exception type with a read-only Data keeps only the original */ }
            }
        }
    }
}
