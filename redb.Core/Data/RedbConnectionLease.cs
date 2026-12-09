using System;
using System.Data;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;

namespace redb.Core.Data
{
    /// <summary>
    /// The connection a redb connection works on, lent for the caller's own commands: the open connection, the
    /// transaction the commands must run in, and a command factory bound to both. Taken by
    /// <see cref="IRedbConnection.LeaseAsync"/>, given back by <see cref="DisposeAsync"/>.
    /// <para>
    /// The connection and the transaction stay redb's (or the ambient transaction's). While the lease is held the
    /// holder must never: commit, roll back or dispose the transaction, or begin one of its own; close, dispose or
    /// reopen the connection, or change its database; change session settings (SET, PRAGMA, isolation level);
    /// leave a data reader open past the release; call redb on the same connection or in the same ambient
    /// transaction (the call is refused at once); swallow a failure of its own command and go on with the
    /// transaction (on PostgreSQL a failed command aborts the transaction for every later command).
    /// </para>
    /// </summary>
    public sealed class RedbConnectionLease : IAsyncDisposable
    {
        private const string NotOpenMessage =
            "The connection of a redb lease was not open when the lease was released: the holder closed it, or it " +
            "broke under the holder's command. The connection belongs to redb or to the ambient transaction; the " +
            "holder must not close, dispose or reopen it.";

        private readonly Action _release;
        private int _released;

        /// <summary>
        /// A lease over <paramref name="connection"/>. <paramref name="release"/> gives the connection back (leaves
        /// the command gates the lease entered); it runs once and must not close the connection.
        /// </summary>
        /// <param name="connection">The open connection the commands run on.</param>
        /// <param name="transaction">The transaction the commands must be bound to, or null when the driver runs
        /// them in the connection's transaction by itself (an enlisted connection, or no transaction).</param>
        /// <param name="release">Gives the connection back; called once by <see cref="DisposeAsync"/>.</param>
        public RedbConnectionLease(DbConnection connection, DbTransaction? transaction, Action release)
        {
            Connection = connection ?? throw new ArgumentNullException(nameof(connection));
            Transaction = transaction;
            _release = release ?? throw new ArgumentNullException(nameof(release));
        }

        /// <summary>The open connection. Not the holder's: never close, dispose or reopen it.</summary>
        public DbConnection Connection { get; }

        /// <summary>
        /// The transaction every command of the holder must be bound to: redb's explicit transaction, or on SQLite
        /// inside a <see cref="System.Transactions.TransactionScope"/> the transaction redb runs on the scope's
        /// connection. Null when the connection was enlisted in the ambient transaction by its driver (PostgreSQL,
        /// SQL Server) or when no transaction is active: commands then need none.
        /// <see cref="CreateCommand"/> binds it already.
        /// </summary>
        public DbTransaction? Transaction { get; }

        /// <summary>A command on <see cref="Connection"/>, bound to <see cref="Transaction"/>. The holder disposes it.</summary>
        public DbCommand CreateCommand()
        {
            if (Volatile.Read(ref _released) != 0)
                throw new ObjectDisposedException(nameof(RedbConnectionLease), "The lease was already released.");
            var command = Connection.CreateCommand();
            command.Transaction = Transaction;
            return command;
        }

        /// <summary>
        /// Gives the connection back. The second call does nothing. Throws <see cref="InvalidOperationException"/>
        /// after the release when the connection is no longer open: the holder closed it, or it broke.
        /// </summary>
        public ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _released, 1) != 0)
                return default;
            var open = Connection.State == ConnectionState.Open;
            _release();
            if (!open)
                throw new InvalidOperationException(NotOpenMessage);
            return default;
        }
    }
}
