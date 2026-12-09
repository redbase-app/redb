using System.Data;
using System.Data.Common;
using Microsoft.Data.SqlClient;

namespace redb.Export.Providers;

/// <summary>
/// Opens the readers of the rows that carry large values (value rows, object headers).
/// <para>
/// On SQL Server a default reader buffers the whole row on <c>ReadAsync</c>, and Microsoft.Data.SqlClient 7.1.1
/// re-parses the received packets of that row on every new packet: one 10 MB value took about 1.7 s and a 50 MB
/// one about 41 s. A reader opened with <see cref="CommandBehavior.SequentialAccess"/> does not buffer the row, and the
/// synchronous column reads that follow it take a 50 MB value in well under a second. The callers read the columns
/// in ascending order, each once, NULL checked first, as that mode requires.
/// </para>
/// <para>
/// PostgreSQL and SQLite have no such cost and keep the plain reader.
/// </para>
/// </summary>
internal static class SequentialRead
{
    /// <summary>Executes the command, with <see cref="CommandBehavior.SequentialAccess"/> on SQL Server.</summary>
    public static Task<DbDataReader> ExecuteReaderAsync(DbCommand command, CancellationToken ct) =>
        command is SqlCommand
            ? command.ExecuteReaderAsync(CommandBehavior.SequentialAccess, ct)
            : command.ExecuteReaderAsync(ct);
}
