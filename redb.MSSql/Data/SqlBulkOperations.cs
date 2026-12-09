using Microsoft.Data.SqlClient;
using redb.Core.Data;
using redb.Core.Models.Entities;
using System.Data;
using System.Text;

namespace redb.MSSql.Data;

/// <summary>
/// MS SQL Server implementation of IBulkOperations using SqlBulkCopy.
/// Much faster than individual INSERTs for large datasets.
/// </summary>
public class SqlBulkOperations : IBulkOperations
{
    private readonly IRedbConnection _db;
    
    /// <summary>
    /// Create bulk operations handler.
    /// Uses the same connection as the context for transaction consistency.
    /// </summary>
    public SqlBulkOperations(IRedbConnection db)
    {
        _db = db ?? throw new ArgumentNullException(nameof(db));
    }

    /// <summary>The timeout of one SqlBulkCopy, read at each load; the context hands its BulkInsertTimeout in.</summary>
    internal Func<TimeSpan?> TimeoutSource { get; init; } = static () => null;

    /// <summary>
    /// Sets <see cref="SqlBulkCopy.BulkCopyTimeout"/> from the configured timeout, rounded up to whole seconds
    /// (<see cref="TimeSpan.Zero"/> is the driver's "no limit"); <c>null</c> keeps the driver's 30 seconds, which the
    /// connection string's Command Timeout does not reach.
    /// </summary>
    internal static void ApplyTimeout(SqlBulkCopy bulkCopy, TimeSpan? timeout)
    {
        if (timeout is { } value)
            bulkCopy.BulkCopyTimeout = (int)Math.Min(int.MaxValue, Math.Ceiling(value.TotalSeconds));
    }

    /// <summary>
    /// Up to this many rows an insert runs as parameterized multi-row INSERT statements, above it through SqlBulkCopy.
    /// <para>
    /// The foreign keys of a bulk load (<c>_values._id_object</c>, <c>_objects._id_parent</c> to <c>PK__objects</c>)
    /// are validated by a plan built for a load of unknown size, which reads <c>PK__objects</c> beyond the keys the load
    /// names and waits for the rows of concurrent writers: two writers that each hold their own new object wait for
    /// each other's, a deadlock between saves of different objects. An INSERT of a few rows validates by a seek per key
    /// and touches only the rows it references. A larger load keeps SqlBulkCopy: measured on SQL Server 2022, the
    /// statements are faster up to a few hundred rows (one object of about 70 values, 50 objects of 4 values) and
    /// slower from several hundred (10 objects, about 700 values), where compiling statements of 2000 parameters
    /// outweighs the bulk load.
    /// </para>
    /// </summary>
    internal const int InsertByStatementMaxRows = 250;

    // SQL Server allows 2100 parameters per command.
    private const int ObjectColumns = 22;
    private const int ValueColumns = 16;
    private const int ObjectRowsPerStatement = 2000 / ObjectColumns;
    private const int ValueRowsPerStatement = 2000 / ValueColumns;

    /// <summary>
    /// Bulk insert objects: statements for a small set, SqlBulkCopy for a large one (<see cref="InsertByStatementMaxRows"/>).
    /// </summary>
    public async Task BulkInsertObjectsAsync(IEnumerable<RedbObjectRow> objects, CancellationToken cancellationToken = default)
    {
        var objectsList = objects.ToList();
        if (objectsList.Count == 0) return;

        if (objectsList.Count <= InsertByStatementMaxRows)
        {
            await _db.ExecuteAtomicAsync(async () =>
            {
                foreach (var chunk in objectsList.Chunk(ObjectRowsPerStatement))
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    await InsertObjectsByStatementAsync(chunk, cancellationToken);
                }
            });
            return;
        }

        await _db.ExecuteAtomicAsync(async () =>
        {
            var conn = (SqlConnection)await _db.GetUnderlyingConnectionAsync();
            var transaction = (_db.CurrentTransaction as SqlRedbTransaction)?.SqlTransaction;
            
            using var bulkCopy = new SqlBulkCopy(conn, SqlBulkCopyOptions.FireTriggers | SqlBulkCopyOptions.CheckConstraints, transaction)
            {
                DestinationTableName = "_objects",
                BatchSize = 5000
            };
            ApplyTimeout(bulkCopy, TimeoutSource());
            
            MapObjectColumns(bulkCopy);
            var dataTable = CreateObjectsDataTable(objectsList);
            await bulkCopy.WriteToServerAsync(dataTable, cancellationToken);
        });
    }

    /// <summary>
    /// Bulk insert values: statements for a small set, SqlBulkCopy for a large one (<see cref="InsertByStatementMaxRows"/>).
    /// The rows keep their order, array parents before their elements.
    /// </summary>
    public async Task BulkInsertValuesAsync(IEnumerable<RedbValue> values, CancellationToken cancellationToken = default)
    {
        var valuesList = values.ToList();
        if (valuesList.Count == 0) return;

        if (valuesList.Count <= InsertByStatementMaxRows)
        {
            await _db.ExecuteAtomicAsync(async () =>
            {
                foreach (var chunk in valuesList.Chunk(ValueRowsPerStatement))
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    await InsertValuesByStatementAsync(chunk, cancellationToken);
                }
            });
            return;
        }

        await _db.ExecuteAtomicAsync(async () =>
        {
            var conn = (SqlConnection)await _db.GetUnderlyingConnectionAsync();
            var transaction = (_db.CurrentTransaction as SqlRedbTransaction)?.SqlTransaction;
            
            using var bulkCopy = new SqlBulkCopy(conn, SqlBulkCopyOptions.FireTriggers | SqlBulkCopyOptions.CheckConstraints, transaction)
            {
                DestinationTableName = "_values",
                BatchSize = 10000
            };
            ApplyTimeout(bulkCopy, TimeoutSource());
            
            MapValueColumns(bulkCopy);
            var dataTable = CreateValuesDataTable(valuesList);
            await bulkCopy.WriteToServerAsync(dataTable, cancellationToken);
        });
    }

    /// <summary>
    /// Bulk update objects using MERGE statement.
    /// Single round-trip for entire batch instead of N individual UPDATEs.
    /// </summary>
    public async Task BulkUpdateObjectsAsync(IEnumerable<RedbObjectRow> objects, CancellationToken cancellationToken = default)
    {
        var objectsList = objects.ToList();
        if (objectsList.Count == 0) return;
        
        // MSSQL parameter limit ~2100, 21 columns per object = max 100 objects per batch
        const int batchSize = 95;
        
        foreach (var batch in objectsList.Chunk(batchSize))
        {
            cancellationToken.ThrowIfCancellationRequested();
            await ExecuteObjectsMergeAsync(batch, cancellationToken);
        }
    }
    
    /// <summary>
    /// Execute MERGE for a batch of objects.
    /// Uses explicit CAST for varbinary columns to avoid type inference errors.
    /// </summary>
    private async Task ExecuteObjectsMergeAsync(RedbObjectRow[] batch, CancellationToken cancellationToken)
    {
        var sb = new StringBuilder();
        var parameters = new List<object>();
        
        sb.AppendLine("MERGE INTO _objects AS target");
        sb.AppendLine("USING (VALUES");
        
        for (int i = 0; i < batch.Length; i++)
        {
            var obj = batch[i];
            var offset = i * 21; // 21 columns per row - keep in sync with the source list and parameter order below
            
            if (i > 0) sb.AppendLine(",");
            // Cast varbinary columns explicitly to avoid type inference errors
            sb.Append($"    (@p{offset}, @p{offset + 1}, @p{offset + 2}, @p{offset + 3}, @p{offset + 4}, ");
            sb.Append($"@p{offset + 5}, @p{offset + 6}, @p{offset + 7}, @p{offset + 8}, @p{offset + 9}, ");
            sb.Append($"@p{offset + 10}, @p{offset + 11}, @p{offset + 12}, @p{offset + 13}, @p{offset + 14}, ");
            sb.Append($"@p{offset + 15}, @p{offset + 16}, CAST(@p{offset + 17} AS VARBINARY(MAX)), @p{offset + 18}, @p{offset + 19}, @p{offset + 20})");
            
            parameters.Add(obj.Id);
            parameters.Add((object?)obj.IdParent ?? DBNull.Value);
            parameters.Add(obj.IdScheme);
            parameters.Add((object?)obj.Name ?? DBNull.Value);
            parameters.Add(obj.IdOwner);
            parameters.Add(obj.IdWhoChange);
            parameters.Add(obj.DateModify);
            parameters.Add((object?)obj.DateBegin ?? DBNull.Value);
            parameters.Add((object?)obj.DateComplete ?? DBNull.Value);
            parameters.Add((object?)obj.Key ?? DBNull.Value);
            parameters.Add((object?)obj.ValueLong ?? DBNull.Value);
            parameters.Add((object?)obj.ValueString ?? DBNull.Value);
            parameters.Add((object?)obj.ValueGuid ?? DBNull.Value);
            parameters.Add((object?)obj.ValueBool ?? DBNull.Value);
            parameters.Add((object?)obj.ValueDouble ?? DBNull.Value);
            parameters.Add((object?)obj.ValueNumeric ?? DBNull.Value);
            parameters.Add((object?)obj.ValueDatetime ?? DBNull.Value);
            parameters.Add((object?)obj.ValueBytes ?? DBNull.Value);
            parameters.Add((object?)obj.Note ?? DBNull.Value);
            parameters.Add((object?)obj.Hash ?? DBNull.Value);
            parameters.Add((object?)obj.ValueUnique ?? DBNull.Value);
        }
        
        sb.AppendLine();
        sb.AppendLine(") AS source(_id, _id_parent, _id_scheme, _name, _id_owner, _id_who_change,");
        sb.AppendLine("            _date_modify, _date_begin, _date_complete, _key, _value_long, _value_string,");
        sb.AppendLine("            _value_guid, _value_bool, _value_double, _value_numeric, _value_datetime,");
        sb.AppendLine("            _value_bytes, _note, _hash, _value_unique)");
        sb.AppendLine("ON target._id = source._id");
        sb.AppendLine("WHEN MATCHED THEN UPDATE SET");
        sb.AppendLine("    _id_parent = source._id_parent,");
        sb.AppendLine("    _id_scheme = source._id_scheme,");
        sb.AppendLine("    _name = source._name,");
        sb.AppendLine("    _id_owner = source._id_owner,");
        sb.AppendLine("    _id_who_change = source._id_who_change,");
        sb.AppendLine("    _date_modify = source._date_modify,");
        sb.AppendLine("    _date_begin = source._date_begin,");
        sb.AppendLine("    _date_complete = source._date_complete,");
        sb.AppendLine("    _key = source._key,");
        sb.AppendLine("    _value_long = source._value_long,");
        sb.AppendLine("    _value_string = source._value_string,");
        sb.AppendLine("    _value_guid = source._value_guid,");
        sb.AppendLine("    _value_bool = source._value_bool,");
        sb.AppendLine("    _value_double = source._value_double,");
        sb.AppendLine("    _value_numeric = source._value_numeric,");
        sb.AppendLine("    _value_datetime = source._value_datetime,");
        sb.AppendLine("    _value_bytes = source._value_bytes,");
        sb.AppendLine("    _note = source._note,");
        sb.AppendLine("    _hash = source._hash,");
        sb.AppendLine("    _value_unique = source._value_unique;");
        
        await _db.ExecuteAsync(sb.ToString(), parameters.ToArray(), cancellationToken);
    }

    /// <summary>
    /// Bulk update values using MERGE statement.
    /// Single round-trip for entire batch instead of N individual UPDATEs.
    /// </summary>
    public async Task BulkUpdateValuesAsync(IEnumerable<RedbValue> values, CancellationToken cancellationToken = default)
    {
        var valuesList = values.ToList();
        if (valuesList.Count == 0) return;
        
        // MSSQL parameter limit ~2100, 14 columns per value = max 150 values per batch
        const int batchSize = 140;
        
        foreach (var batch in valuesList.Chunk(batchSize))
        {
            cancellationToken.ThrowIfCancellationRequested();
            await ExecuteValuesMergeAsync(batch, cancellationToken);
        }
    }
    
    /// <summary>
    /// Execute MERGE for a batch of values.
    /// Uses explicit CAST for varbinary columns to avoid type inference errors.
    /// </summary>
    private async Task ExecuteValuesMergeAsync(RedbValue[] batch, CancellationToken cancellationToken)
    {
        var sb = new StringBuilder();
        var parameters = new List<object>();
        
        sb.AppendLine("MERGE INTO _values AS target");
        sb.AppendLine("USING (VALUES");
        
        for (int i = 0; i < batch.Length; i++)
        {
            var val = batch[i];
            var offset = i * 14; // 14 columns per row - keep in sync with the source list and parameter order below
            
            if (i > 0) sb.AppendLine(",");
            // Cast varbinary column (_ByteArray at offset+7) explicitly
            sb.Append($"    (@p{offset}, @p{offset + 1}, @p{offset + 2}, @p{offset + 3}, @p{offset + 4}, ");
            sb.Append($"@p{offset + 5}, @p{offset + 6}, CAST(@p{offset + 7} AS VARBINARY(MAX)), @p{offset + 8}, @p{offset + 9}, ");
            sb.Append($"@p{offset + 10}, @p{offset + 11}, @p{offset + 12}, @p{offset + 13})");
            
            parameters.Add(val.Id);
            parameters.Add((object?)val.String ?? DBNull.Value);
            parameters.Add((object?)val.Long ?? DBNull.Value);
            parameters.Add((object?)val.Guid ?? DBNull.Value);
            parameters.Add((object?)val.Double ?? DBNull.Value);
            parameters.Add((object?)val.DateTimeOffset ?? DBNull.Value);
            parameters.Add((object?)val.Boolean ?? DBNull.Value);
            parameters.Add((object?)val.ByteArray ?? DBNull.Value);
            parameters.Add((object?)val.Numeric ?? DBNull.Value);
            parameters.Add((object?)val.ListItem ?? DBNull.Value);
            parameters.Add((object?)val.Object ?? DBNull.Value);
            parameters.Add((object?)val.Unique ?? DBNull.Value);
            parameters.Add((object?)val.ArrayParentId ?? DBNull.Value);
            parameters.Add((object?)val.ArrayIndex ?? DBNull.Value);
        }
        
        sb.AppendLine();
        sb.AppendLine(") AS source(_id, _String, _Long, _Guid, _Double, _DateTimeOffset, _Boolean,");
        sb.AppendLine("            _ByteArray, _Numeric, _ListItem, _Object, _unique, _array_parent_id, _array_index)");
        sb.AppendLine("ON target._id = source._id");
        sb.AppendLine("WHEN MATCHED THEN UPDATE SET");
        sb.AppendLine("    [_String] = source._String,");
        sb.AppendLine("    [_Long] = source._Long,");
        sb.AppendLine("    [_Guid] = source._Guid,");
        sb.AppendLine("    [_Double] = source._Double,");
        sb.AppendLine("    [_DateTimeOffset] = source._DateTimeOffset,");
        sb.AppendLine("    [_Boolean] = source._Boolean,");
        sb.AppendLine("    [_ByteArray] = source._ByteArray,");
        sb.AppendLine("    [_Numeric] = source._Numeric,");
        sb.AppendLine("    [_ListItem] = source._ListItem,");
        sb.AppendLine("    [_Object] = source._Object,");
        sb.AppendLine("    [_unique] = source._unique,");
        sb.AppendLine("    [_array_parent_id] = source._array_parent_id,");
        sb.AppendLine("    [_array_index] = source._array_index;");
        
        await _db.ExecuteAsync(sb.ToString(), parameters.ToArray(), cancellationToken);
    }

    /// <summary>
    /// Bulk delete objects by IDs.
    /// </summary>
    public async Task BulkDeleteObjectsAsync(IEnumerable<long> objectIds, CancellationToken cancellationToken = default)
    {
        var ids = objectIds.ToArray();
        if (ids.Length == 0) return;
        
        // MSSQL uses STRING_SPLIT instead of array parameter
        var idList = string.Join(",", ids);
        await _db.ExecuteAsync(
            $"DELETE FROM _objects WHERE _id IN (SELECT CAST(value AS BIGINT) FROM STRING_SPLIT(@p0, ','))",
            new object[] { idList }, cancellationToken);
    }

    /// <summary>
    /// Bulk delete values by IDs.
    /// </summary>
    public async Task BulkDeleteValuesAsync(IEnumerable<long> valueIds, CancellationToken cancellationToken = default)
    {
        var ids = valueIds.ToArray();
        if (ids.Length == 0) return;
        
        var idList = string.Join(",", ids);
        await _db.ExecuteAsync(
            $"DELETE FROM _values WHERE _id IN (SELECT CAST(value AS BIGINT) FROM STRING_SPLIT(@p0, ','))",
            new object[] { idList }, cancellationToken);
    }

    /// <summary>
    /// Bulk delete values by object IDs.
    /// </summary>
    public async Task BulkDeleteValuesByObjectIdsAsync(IEnumerable<long> objectIds, CancellationToken cancellationToken = default)
    {
        var ids = objectIds.ToArray();
        if (ids.Length == 0) return;
        
        var idList = string.Join(",", ids);
        await _db.ExecuteAsync(
            $"DELETE FROM _values WHERE _id_object IN (SELECT CAST(value AS BIGINT) FROM STRING_SPLIT(@p0, ','))",
            new object[] { idList }, cancellationToken);
    }
    
    /// <summary>
    /// Bulk delete values by ListItem IDs.
    /// </summary>
    public async Task BulkDeleteValuesByListItemIdsAsync(IEnumerable<long> listItemIds, CancellationToken cancellationToken = default)
    {
        var ids = listItemIds.ToArray();
        if (ids.Length == 0) return;

        // Deliberately NOT the STRING_SPLIT form the other bulk deletes use. _ListItem is
        // covered by a FILTERED index (IX__values__ListItem_not_null), and SQL Server does not
        // match a filtered index through the STRING_SPLIT semi-join - the plan degrades to a
        // full clustered scan of _values (tens of seconds cold on millions of rows). The
        // _id/_id_object deletes above sit on unfiltered indexes, where the semi-join seeks
        // fine. A parameterized IN list seeks the filtered index; chunked to stay well under
        // the 2100-parameter limit.
        const int chunkSize = 500;
        await _db.ExecuteAtomicAsync(async () =>
        {
            for (var offset = 0; offset < ids.Length; offset += chunkSize)
            {
                var count = Math.Min(chunkSize, ids.Length - offset);
                var sb = new StringBuilder("DELETE FROM _values WHERE _ListItem IN (");
                var parameters = new object[count];
                for (var i = 0; i < count; i++)
                {
                    if (i > 0) sb.Append(", ");
                    sb.Append("@p").Append(i);
                    parameters[i] = ids[offset + i];
                }
                sb.Append(')');
                await _db.ExecuteAsync(sb.ToString(), parameters, cancellationToken);
            }
        }, cancellationToken);
    }

    // === INSERT BY STATEMENT (small sets, see InsertByStatementMaxRows) ===

    private async Task InsertObjectsByStatementAsync(RedbObjectRow[] rows, CancellationToken cancellationToken)
    {
        var sb = new StringBuilder();
        var parameters = new List<object>(rows.Length * ObjectColumns);

        sb.AppendLine("INSERT INTO _objects (_id, _id_parent, _id_scheme, _name, _id_owner, _id_who_change, _date_create,");
        sb.AppendLine("    _date_modify, _date_begin, _date_complete, _key, _value_long, _value_string, _value_guid, _value_bool,");
        sb.AppendLine("    _value_double, _value_numeric, _value_datetime, _value_bytes, _note, _hash, _value_unique)");
        sb.Append("VALUES");

        for (var i = 0; i < rows.Length; i++)
        {
            var obj = rows[i];
            var p = i * ObjectColumns;
            if (i > 0) sb.Append(',');
            sb.Append($"\n    (@p{p}, @p{p + 1}, @p{p + 2}, @p{p + 3}, @p{p + 4}, @p{p + 5}, @p{p + 6}, @p{p + 7}, @p{p + 8}, ");
            sb.Append($"@p{p + 9}, @p{p + 10}, @p{p + 11}, @p{p + 12}, @p{p + 13}, @p{p + 14}, @p{p + 15}, @p{p + 16}, ");
            sb.Append($"@p{p + 17}, @p{p + 18}, @p{p + 19}, @p{p + 20}, @p{p + 21})");

            parameters.Add(Long(obj.Id));
            parameters.Add(Long(obj.IdParent));
            parameters.Add(Long(obj.IdScheme));
            parameters.Add(Text(obj.Name));
            parameters.Add(Long(obj.IdOwner));
            parameters.Add(Long(obj.IdWhoChange));
            parameters.Add(Moment(obj.DateCreate));
            parameters.Add(Moment(obj.DateModify));
            parameters.Add(Moment(obj.DateBegin));
            parameters.Add(Moment(obj.DateComplete));
            parameters.Add(Long(obj.Key));
            parameters.Add(Long(obj.ValueLong));
            parameters.Add(Text(obj.ValueString));
            parameters.Add(Uuid(obj.ValueGuid));
            parameters.Add(Bit(obj.ValueBool));
            parameters.Add(Float(obj.ValueDouble));
            parameters.Add(Numeric(obj.ValueNumeric));
            parameters.Add(Moment(obj.ValueDatetime));
            parameters.Add(Bytes(obj.ValueBytes));
            parameters.Add(Text(obj.Note));
            parameters.Add(Uuid(obj.Hash));
            parameters.Add(Text(obj.ValueUnique));
        }

        await _db.ExecuteAsync(sb.ToString(), parameters.ToArray(), cancellationToken);
    }

    private async Task InsertValuesByStatementAsync(RedbValue[] rows, CancellationToken cancellationToken)
    {
        var sb = new StringBuilder();
        var parameters = new List<object>(rows.Length * ValueColumns);

        sb.AppendLine("INSERT INTO _values (_id, _id_structure, _id_object, [_String], [_Long], [_Guid], [_Double],");
        sb.AppendLine("    [_DateTimeOffset], [_Boolean], [_ByteArray], [_Numeric], [_ListItem], [_Object], [_unique],");
        sb.AppendLine("    [_array_parent_id], [_array_index])");
        sb.Append("VALUES");

        for (var i = 0; i < rows.Length; i++)
        {
            var val = rows[i];
            var p = i * ValueColumns;
            if (i > 0) sb.Append(',');
            sb.Append($"\n    (@p{p}, @p{p + 1}, @p{p + 2}, @p{p + 3}, @p{p + 4}, @p{p + 5}, @p{p + 6}, @p{p + 7}, @p{p + 8}, ");
            sb.Append($"@p{p + 9}, @p{p + 10}, @p{p + 11}, @p{p + 12}, @p{p + 13}, @p{p + 14}, @p{p + 15})");

            parameters.Add(Long(val.Id));
            parameters.Add(Long(val.IdStructure));
            parameters.Add(Long(val.IdObject));
            parameters.Add(Text(val.String));
            parameters.Add(Long(val.Long));
            parameters.Add(Uuid(val.Guid));
            parameters.Add(Float(val.Double));
            parameters.Add(Moment(val.DateTimeOffset));
            parameters.Add(Bit(val.Boolean));
            parameters.Add(Bytes(val.ByteArray));
            parameters.Add(Numeric(val.Numeric));
            parameters.Add(Long(val.ListItem));
            parameters.Add(Long(val.Object));
            parameters.Add(Uuid(val.Unique));
            parameters.Add(Long(val.ArrayParentId));
            parameters.Add(Text(val.ArrayIndex));
        }

        await _db.ExecuteAsync(sb.ToString(), parameters.ToArray(), cancellationToken);
    }

    // Declared parameters: one type and size per column whatever the value (strings and bytes as MAX, decimals as the
    // columns' DECIMAL(38, 18)), so a statement's parameter list depends on its row count only and its plan is reused.
    // Inferred from the values, every new string length or decimal scale declared a new list and compiled a new plan.
    // MAX keeps an over-long value an error of the column, never a silent cut at a declared size.
    private static SqlParameter Long(long? value) => new() { SqlDbType = SqlDbType.BigInt, Value = (object?)value ?? DBNull.Value };
    private static SqlParameter Text(string? value) => new() { SqlDbType = SqlDbType.NVarChar, Size = -1, Value = (object?)value ?? DBNull.Value };
    private static SqlParameter Uuid(Guid? value) => new() { SqlDbType = SqlDbType.UniqueIdentifier, Value = (object?)value ?? DBNull.Value };
    private static SqlParameter Bit(bool? value) => new() { SqlDbType = SqlDbType.Bit, Value = (object?)value ?? DBNull.Value };
    private static SqlParameter Float(double? value) => new() { SqlDbType = SqlDbType.Float, Value = (object?)value ?? DBNull.Value };
    private static SqlParameter Numeric(decimal? value) => new() { SqlDbType = SqlDbType.Decimal, Precision = 38, Scale = 18, Value = (object?)value ?? DBNull.Value };
    private static SqlParameter Moment(DateTimeOffset? value) => new() { SqlDbType = SqlDbType.DateTimeOffset, Scale = 7, Value = (object?)value ?? DBNull.Value };
    private static SqlParameter Bytes(byte[]? value) => new() { SqlDbType = SqlDbType.VarBinary, Size = -1, Value = (object?)value ?? DBNull.Value };

    // === COLUMN MAPPINGS ===
    
    private static void MapObjectColumns(SqlBulkCopy bulkCopy)
    {
        bulkCopy.ColumnMappings.Add("_id", "_id");
        bulkCopy.ColumnMappings.Add("_id_parent", "_id_parent");
        bulkCopy.ColumnMappings.Add("_id_scheme", "_id_scheme");
        bulkCopy.ColumnMappings.Add("_name", "_name");
        bulkCopy.ColumnMappings.Add("_id_owner", "_id_owner");
        bulkCopy.ColumnMappings.Add("_id_who_change", "_id_who_change");
        bulkCopy.ColumnMappings.Add("_date_create", "_date_create");
        bulkCopy.ColumnMappings.Add("_date_modify", "_date_modify");
        bulkCopy.ColumnMappings.Add("_date_begin", "_date_begin");
        bulkCopy.ColumnMappings.Add("_date_complete", "_date_complete");
        bulkCopy.ColumnMappings.Add("_key", "_key");
        bulkCopy.ColumnMappings.Add("_value_long", "_value_long");
        bulkCopy.ColumnMappings.Add("_value_string", "_value_string");
        bulkCopy.ColumnMappings.Add("_value_guid", "_value_guid");
        bulkCopy.ColumnMappings.Add("_value_bool", "_value_bool");
        bulkCopy.ColumnMappings.Add("_value_double", "_value_double");
        bulkCopy.ColumnMappings.Add("_value_numeric", "_value_numeric");
        bulkCopy.ColumnMappings.Add("_value_datetime", "_value_datetime");
        bulkCopy.ColumnMappings.Add("_value_bytes", "_value_bytes");
        bulkCopy.ColumnMappings.Add("_note", "_note");
        bulkCopy.ColumnMappings.Add("_hash", "_hash");
        bulkCopy.ColumnMappings.Add("_value_unique", "_value_unique");
    }
    
    private static void MapValueColumns(SqlBulkCopy bulkCopy)
    {
        bulkCopy.ColumnMappings.Add("_id", "_id");
        bulkCopy.ColumnMappings.Add("_id_structure", "_id_structure");
        bulkCopy.ColumnMappings.Add("_id_object", "_id_object");
        bulkCopy.ColumnMappings.Add("_String", "_String");
        bulkCopy.ColumnMappings.Add("_Long", "_Long");
        bulkCopy.ColumnMappings.Add("_Guid", "_Guid");
        bulkCopy.ColumnMappings.Add("_Double", "_Double");
        bulkCopy.ColumnMappings.Add("_DateTimeOffset", "_DateTimeOffset");
        bulkCopy.ColumnMappings.Add("_Boolean", "_Boolean");
        bulkCopy.ColumnMappings.Add("_ByteArray", "_ByteArray");
        bulkCopy.ColumnMappings.Add("_Numeric", "_Numeric");
        bulkCopy.ColumnMappings.Add("_ListItem", "_ListItem");
        bulkCopy.ColumnMappings.Add("_Object", "_Object");
        bulkCopy.ColumnMappings.Add("_unique", "_unique");
        bulkCopy.ColumnMappings.Add("_array_parent_id", "_array_parent_id");
        bulkCopy.ColumnMappings.Add("_array_index", "_array_index");
    }

    // === DATA TABLE CREATION ===
    
    private static DataTable CreateObjectsDataTable(List<RedbObjectRow> objects)
    {
        var dt = new DataTable("_objects");
        
        dt.Columns.Add("_id", typeof(long));
        dt.Columns.Add("_id_parent", typeof(long));
        dt.Columns.Add("_id_scheme", typeof(long));
        dt.Columns.Add("_name", typeof(string));
        dt.Columns.Add("_id_owner", typeof(long));
        dt.Columns.Add("_id_who_change", typeof(long));
        dt.Columns.Add("_date_create", typeof(DateTimeOffset));
        dt.Columns.Add("_date_modify", typeof(DateTimeOffset));
        dt.Columns.Add("_date_begin", typeof(DateTimeOffset));
        dt.Columns.Add("_date_complete", typeof(DateTimeOffset));
        dt.Columns.Add("_key", typeof(long));
        dt.Columns.Add("_value_long", typeof(long));
        dt.Columns.Add("_value_string", typeof(string));
        dt.Columns.Add("_value_guid", typeof(Guid));
        dt.Columns.Add("_value_bool", typeof(bool));
        dt.Columns.Add("_value_double", typeof(double));
        dt.Columns.Add("_value_numeric", typeof(decimal));
        dt.Columns.Add("_value_datetime", typeof(DateTimeOffset));
        dt.Columns.Add("_value_bytes", typeof(byte[]));
        dt.Columns.Add("_note", typeof(string));
        dt.Columns.Add("_hash", typeof(Guid));
        dt.Columns.Add("_value_unique", typeof(string));
        
        foreach (var obj in objects)
        {
            dt.Rows.Add(
                obj.Id,
                (object?)obj.IdParent ?? DBNull.Value,
                obj.IdScheme,
                (object?)obj.Name ?? DBNull.Value,
                obj.IdOwner,
                obj.IdWhoChange,
                obj.DateCreate,
                obj.DateModify,
                (object?)obj.DateBegin ?? DBNull.Value,
                (object?)obj.DateComplete ?? DBNull.Value,
                (object?)obj.Key ?? DBNull.Value,
                (object?)obj.ValueLong ?? DBNull.Value,
                (object?)obj.ValueString ?? DBNull.Value,
                (object?)obj.ValueGuid ?? DBNull.Value,
                (object?)obj.ValueBool ?? DBNull.Value,
                (object?)obj.ValueDouble ?? DBNull.Value,
                (object?)obj.ValueNumeric ?? DBNull.Value,
                (object?)obj.ValueDatetime ?? DBNull.Value,
                (object?)obj.ValueBytes ?? DBNull.Value,
                (object?)obj.Note ?? DBNull.Value,
                (object?)obj.Hash ?? DBNull.Value,
                (object?)obj.ValueUnique ?? DBNull.Value
            );
        }
        
        return dt;
    }
    
    private static DataTable CreateValuesDataTable(List<RedbValue> values)
    {
        var dt = new DataTable("_values");
        
        dt.Columns.Add("_id", typeof(long));
        dt.Columns.Add("_id_structure", typeof(long));
        dt.Columns.Add("_id_object", typeof(long));
        dt.Columns.Add("_String", typeof(string));
        dt.Columns.Add("_Long", typeof(long));
        dt.Columns.Add("_Guid", typeof(Guid));
        dt.Columns.Add("_Double", typeof(double));
        dt.Columns.Add("_DateTimeOffset", typeof(DateTimeOffset));
        dt.Columns.Add("_Boolean", typeof(bool));
        dt.Columns.Add("_ByteArray", typeof(byte[]));
        dt.Columns.Add("_Numeric", typeof(decimal));
        dt.Columns.Add("_ListItem", typeof(long));
        dt.Columns.Add("_Object", typeof(long));
        dt.Columns.Add("_unique", typeof(Guid));
        dt.Columns.Add("_array_parent_id", typeof(long));
        dt.Columns.Add("_array_index", typeof(string));
        
        foreach (var val in values)
        {
            dt.Rows.Add(
                val.Id,
                val.IdStructure,
                val.IdObject,
                (object?)val.String ?? DBNull.Value,
                (object?)val.Long ?? DBNull.Value,
                (object?)val.Guid ?? DBNull.Value,
                (object?)val.Double ?? DBNull.Value,
                (object?)val.DateTimeOffset ?? DBNull.Value,
                (object?)val.Boolean ?? DBNull.Value,
                (object?)val.ByteArray ?? DBNull.Value,
                (object?)val.Numeric ?? DBNull.Value,
                (object?)val.ListItem ?? DBNull.Value,
                (object?)val.Object ?? DBNull.Value,
                (object?)val.Unique ?? DBNull.Value,
                (object?)val.ArrayParentId ?? DBNull.Value,
                (object?)val.ArrayIndex ?? DBNull.Value
            );
        }
        
        return dt;
    }
}

