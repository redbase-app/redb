using redb.Core.Query;
using redb.Core.Utils;

namespace redb.MSSql.Sql;

/// <summary>
/// MS SQL Server implementation of ISqlDialect.
/// Uses SQL Server 2016+ features (JSON, STRING_SPLIT, sequences).
/// Parameters use @p0, @p1 format (converted from $1, $2 in SqlRedbConnection).
/// </summary>
public class MsSqlDialect : ISqlDialect
{
    public string ProviderName => "MSSql";
    
    /// <summary>
    /// MSSQL pagination: OFFSET n ROWS FETCH NEXT m ROWS ONLY.
    /// Requires ORDER BY clause in the query.
    /// </summary>
    public string FormatPagination(int? limit, int? offset)
    {
        if (!limit.HasValue && !offset.HasValue) return string.Empty;
        
        var off = offset ?? 0;
        var lim = limit ?? int.MaxValue;
        
        return $"OFFSET {off} ROWS FETCH NEXT {lim} ROWS ONLY";
    }
    
    public string WrapSubquery(string subquery, string alias)
        => $"({subquery}) AS {alias}";
    
    /// <summary>
    /// PVT via subquery with TOP 1 (MSSQL doesn't have array_agg FILTER).
    /// </summary>
    public string FormatPvtColumn(long structureId, string dbColumn, string alias)
        => $"(SELECT TOP 1 {dbColumn} FROM _values v2 WHERE v2._id_object = v._id_object AND v2._id_structure = {structureId}) AS [{alias}]";
    
    /// <summary>
    /// MSSQL uses IN with STRING_SPLIT for array containment.
    /// </summary>
    public string FormatArrayContains(string column, string paramName)
        => $"{column} IN (SELECT CAST(value AS BIGINT) FROM STRING_SPLIT({paramName}, ','))";
    
    public string GetDbTypeName(string redbType) => redbType switch
    {
        "Long" => "bigint",
        "String" => "nvarchar(max)",
        "Boolean" => "bit",
        "DateTime" => "datetimeoffset",
        "DateTimeOffset" => "datetimeoffset",
        "Double" => "float",
        "Numeric" => "decimal(38,18)",
        "Guid" => "uniqueidentifier",
        "ByteArray" => "varbinary(max)",
        _ => "nvarchar(max)"
    };
    
    /// <summary>
    /// MSSQL parameter format (@p0, @p1, etc.).
    /// Note: SqlRedbConnection converts $1 to @p0 automatically.
    /// </summary>
    public string FormatParameter(int index)
        => $"@p{index - 1}";
    
    public string QuoteIdentifier(string name)
        // SQL Server escapes a closing bracket by doubling it. Without this a name like
        // `a]b; SELECT 1--` closes the identifier and the rest becomes SQL (SQLI-PoC p.7).
        => "[" + name.Replace("]", "]]") + "]";

    /// <summary>
    /// Returns the expression unchanged, and unlike SQLite this is not a gap being papered over.
    /// SQL Server's default collation (SQL_Latin1_General_CP1_CI_AS and its regional siblings) is
    /// already case-insensitive for every script, Cyrillic and Greek included, so LIKE, LOWER and
    /// UPPER fold correctly with no help. A database deliberately created with a case-SENSITIVE
    /// collation is a decision by whoever created it, and silently overriding it here would defeat
    /// that decision.
    /// </summary>
    public string FoldCase(string expression) => expression;

    public string FormatCaseInsensitiveLike(string column, string parameter)
        // ESCAPE '\\' is REQUIRED because UserProviderBase.EscapeLikeWildcards
        // escapes '_', '%', '\' with a leading backslash to make them literal.
        // PG defaults to '\' as the LIKE escape, SQL Server does NOT — without
        // this clause a search for an exact email like 'reset_53f4f0f9@…' (which
        // becomes the pattern 'reset\_53f4f0f9@…') is compared as the literal
        // string starting with 'reset\_' rather than 'reset_', and no row matches.
        // MSSQL case-insensitivity comes from the column collation default
        // (SQL_Latin1_General_CP1_CI_AS); no ILIKE / explicit COLLATE needed.
        => $"{column} LIKE {parameter} ESCAPE '\\'";
    
    public string FormatDateTimeLiteral(DateTime dt)
        => $"'{DateTimeConverter.NormalizeForStorage(dt):yyyy-MM-ddTHH:mm:ss.ffffffZ}'";
    
    public string FormatDateTimeOffsetLiteral(DateTimeOffset dto)
        => $"'{dto.UtcDateTime:yyyy-MM-ddTHH:mm:ss.ffffffZ}'";

    // N: _String is nvarchar; a plain '...' is varchar and loses every character outside the code page.
    public string FormatStringLiteral(string value)
        => "N'" + value.Replace("'", "''") + "'";
    
    // ============================================================
    // === ROLES SQL ===
    // ============================================================
    
    public string Roles_SelectById() =>
        "SELECT _id AS Id, _name AS Name, _id_configuration AS IdConfiguration FROM _roles WHERE _id = @p0";
    
    public string Roles_SelectByName() =>
        "SELECT _id AS Id, _name AS Name, _id_configuration AS IdConfiguration FROM _roles WHERE _name = @p0";
    
    public string Roles_SelectAll() =>
        "SELECT _id AS Id, _name AS Name, _id_configuration AS IdConfiguration FROM _roles ORDER BY _name";
    
    public string Roles_Insert() =>
        "INSERT INTO _roles (_id, _name) VALUES (@p0, @p1)";
    
    public string Roles_UpdateName() =>
        "UPDATE _roles SET _name = @p0 WHERE _id = @p1";
    
    public string Roles_Delete() =>
        "DELETE FROM _roles WHERE _id = @p0";
    
    public string Roles_ExistsByName() =>
        "SELECT _id FROM _roles WHERE _name = @p0";
    
    public string Roles_ExistsByNameExcluding() =>
        "SELECT _id FROM _roles WHERE _name = @p0 AND _id != @p1";
    
    public string Roles_Count() =>
        "SELECT COUNT(*) FROM _roles";
    
    public string Roles_UpdateConfiguration() =>
        "UPDATE _roles SET _id_configuration = @p0 WHERE _id = @p1";
    
    public string Roles_SelectConfigurationId() =>
        "SELECT _id_configuration FROM _roles WHERE _id = @p0";
    
    // ============================================================
    // === USERS_ROLES SQL ===
    // ============================================================
    
    public string UsersRoles_Insert() =>
        "INSERT INTO _users_roles (_id, _id_user, _id_role) VALUES (@p0, @p1, @p2)";
    
    public string UsersRoles_Delete() =>
        "DELETE FROM _users_roles WHERE _id_user = @p0 AND _id_role = @p1";
    
    public string UsersRoles_DeleteByUser() =>
        "DELETE FROM _users_roles WHERE _id_user = @p0";
    
    public string UsersRoles_DeleteByRole() =>
        "DELETE FROM _users_roles WHERE _id_role = @p0";
    
    public string UsersRoles_Exists() =>
        "SELECT _id FROM _users_roles WHERE _id_user = @p0 AND _id_role = @p1";
    
    public string UsersRoles_SelectRolesByUser() =>
        """
        SELECT r._id AS Id, r._name AS Name, r._id_configuration AS IdConfiguration
        FROM _roles r
        INNER JOIN _users_roles ur ON ur._id_role = r._id
        WHERE ur._id_user = @p0
        ORDER BY r._name
        """;
    
    public string UsersRoles_SelectUsersByRole() =>
        """
        SELECT u._id, u._login, u._name, u._password, u._phone, u._email,
               u._enabled, u._date_register, u._date_dismiss,
               u._key, u._code_int, u._code_string, u._code_guid, u._note, u._hash
        FROM _users u
        INNER JOIN _users_roles ur ON ur._id_user = u._id
        WHERE ur._id_role = @p0
        ORDER BY u._name
        """;
    
    public string UsersRoles_CountByRole() =>
        "SELECT COUNT(*) FROM _users_roles WHERE _id_role = @p0";
    
    // ============================================================
    // === USERS SQL ===
    // ============================================================
    
    public string Users_ExistsById() =>
        "SELECT _id FROM _users WHERE _id = @p0";
    
    public string Users_SelectIdByLogin() =>
        "SELECT _id FROM _users WHERE _login = @p0";
    
    // ============================================================
    // === PERMISSIONS SQL ===
    // ============================================================
    
    public string Permissions_DeleteByRole() =>
        "DELETE FROM _permissions WHERE _id_role = @p0";
    
    /// <summary>
    /// Uses MSSQL function get_user_permissions_for_object() from redb_permissions.sql.
    /// </summary>
    public string Permissions_GetEffectiveForObject() =>
        "SELECT * FROM dbo.get_user_permissions_for_object(@p0, @p1)";

    public string Permissions_GetEffectiveForObjects() =>
        """
        SELECT CAST(ids.value AS BIGINT) AS object_id, p.user_id, p.permission_source_id, p.permission_type, p._id_role,
               p._id_user, p.can_select, p.can_insert, p.can_update, p.can_delete
        FROM STRING_SPLIT(@p0, ',') ids
        CROSS APPLY dbo.get_user_permissions_for_object(CAST(ids.value AS BIGINT), @p1) p
        """;
    
    public string Permissions_SelectReadableObjectIds() =>
        """
        SELECT DISTINCT p.object_id 
        FROM dbo.get_user_permissions_for_object(NULL, @p0) p
        WHERE p.can_select = 1
        """;
    
    public string Permissions_Insert() =>
        """
        INSERT INTO _permissions (_id, _id_user, _id_role, _id_ref, _select, _insert, _update, _delete)
        VALUES (@p0, @p1, @p2, @p3, @p4, @p5, @p6, @p7)
        """;
    
    public string Permissions_Update() =>
        "UPDATE _permissions SET _select = @p0, _insert = @p1, _update = @p2, _delete = @p3 WHERE _id = @p4";
    
    public string Permissions_Delete() =>
        "DELETE FROM _permissions WHERE _id = @p0";
    
    public string Permissions_SelectById() =>
        """
        SELECT _id AS Id, _id_user AS IdUser, _id_role AS IdRole, _id_ref AS IdRef, 
               _select AS [Select], _insert AS [Insert], _update AS [Update], _delete AS [Delete]
        FROM _permissions WHERE _id = @p0
        """;
    
    public string Permissions_SelectAllColumns() =>
        """
        SELECT _id AS Id, _id_user AS IdUser, _id_role AS IdRole, _id_ref AS IdRef,
               _select AS [Select], _insert AS [Insert], _update AS [Update], _delete AS [Delete]
        FROM _permissions
        """;
    
    public string Permissions_CountFrom() =>
        "SELECT COUNT(*) FROM _permissions";
    
    public string Permissions_SelectByUser() =>
        """
        SELECT _id AS Id, _id_user AS IdUser, _id_role AS IdRole, _id_ref AS IdRef,
               _select AS [Select], _insert AS [Insert], _update AS [Update], _delete AS [Delete]
        FROM _permissions WHERE _id_user = @p0
        """;
    
    public string Permissions_SelectByRole() =>
        """
        SELECT _id AS Id, _id_user AS IdUser, _id_role AS IdRole, _id_ref AS IdRef,
               _select AS [Select], _insert AS [Insert], _update AS [Update], _delete AS [Delete]
        FROM _permissions WHERE _id_role = @p0
        """;
    
    public string Permissions_SelectByObject() =>
        """
        SELECT _id AS Id, _id_user AS IdUser, _id_role AS IdRole, _id_ref AS IdRef,
               _select AS [Select], _insert AS [Insert], _update AS [Update], _delete AS [Delete]
        FROM _permissions WHERE _id_ref = @p0 OR _id_ref = 0
        """;
    
    /// <summary>
    /// MSSQL equivalent of IS NOT DISTINCT FROM.
    /// </summary>
    public string Permissions_SelectByUserRoleObject() =>
        """
        SELECT _id AS Id, _select AS [Select], _insert AS [Insert], _update AS [Update], _delete AS [Delete]
        FROM _permissions 
        WHERE ((_id_user = @p0) OR (_id_user IS NULL AND @p0 IS NULL)) 
          AND ((_id_role = @p1) OR (_id_role IS NULL AND @p1 IS NULL)) 
          AND _id_ref = @p2
        """;
    
    public string Permissions_DeleteByUserRoleObject() =>
        """
        DELETE FROM _permissions 
        WHERE ((_id_user = @p0) OR (_id_user IS NULL AND @p0 IS NULL)) 
          AND ((_id_role = @p1) OR (_id_role IS NULL AND @p1 IS NULL)) 
          AND _id_ref = @p2
        """;
    
    public string Permissions_DeleteByUser() =>
        "DELETE FROM _permissions WHERE _id_user = @p0";
    
    public string Permissions_Count() =>
        "SELECT COUNT(*) FROM _permissions";
    
    public string Permissions_CountByUser() =>
        "SELECT COUNT(*) FROM _permissions WHERE _id_user = @p0";
    
    public string Permissions_CountByRole() =>
        "SELECT COUNT(*) FROM _permissions WHERE _id_role = @p0";
    
    public string Permissions_SelectUserRoleIds() =>
        "SELECT _id_role AS IdRole FROM _users_roles WHERE _id_user = @p0";
    
    // ============================================================
    // === USERS SQL (full) ===
    // ============================================================
    
    public string Users_SelectAllColumns() =>
        """
        SELECT _id AS Id, _login AS Login, _name AS Name, _password AS Password, 
               _phone AS Phone, _email AS Email, _enabled AS Enabled,
               _date_register AS DateRegister, _date_dismiss AS DateDismiss,
               _key AS [Key], _code_int AS CodeInt, _code_string AS CodeString,
               _code_guid AS CodeGuid, _note AS Note, _hash AS Hash
        FROM _users
        """;
    
    public string Users_CountFrom() =>
        "SELECT COUNT(*) FROM _users";
    
    public string Users_SelectById() =>
        """
        SELECT _id AS Id, _login AS Login, _name AS Name, _password AS Password, 
               _phone AS Phone, _email AS Email, _enabled AS Enabled,
               _date_register AS DateRegister, _date_dismiss AS DateDismiss,
               _key AS [Key], _code_int AS CodeInt, _code_string AS CodeString,
               _code_guid AS CodeGuid, _note AS Note, _hash AS Hash
        FROM _users WHERE _id = @p0
        """;
    
    public string Users_SelectByIds() =>
        """
        SELECT _id AS Id, _login AS Login, _name AS Name, _password AS Password, 
               _phone AS Phone, _email AS Email, _enabled AS Enabled,
               _date_register AS DateRegister, _date_dismiss AS DateDismiss,
               _key AS [Key], _code_int AS CodeInt, _code_string AS CodeString,
               _code_guid AS CodeGuid, _note AS Note, _hash AS Hash
        FROM _users WHERE _id IN (SELECT CAST(value AS BIGINT) FROM STRING_SPLIT(@p0, ','))
        """;
    
    public string Users_SelectByLogin() =>
        """
        SELECT _id AS Id, _login AS Login, _name AS Name, _password AS Password,
               _phone AS Phone, _email AS Email, _enabled AS Enabled,
               _date_register AS DateRegister, _date_dismiss AS DateDismiss,
               _key AS [Key], _code_int AS CodeInt, _code_string AS CodeString,
               _code_guid AS CodeGuid, _note AS Note, _hash AS Hash
        FROM _users WHERE _login = @p0
        """;

    // Case-insensitive email lookup. Mirrors the PostgreSQL recipe — see PostgreSqlDialect
    // for the contract notes.
    public string Users_SelectByEmail() =>
        """
        SELECT TOP 1 _id AS Id, _login AS Login, _name AS Name, _password AS Password,
               _phone AS Phone, _email AS Email, _enabled AS Enabled,
               _date_register AS DateRegister, _date_dismiss AS DateDismiss,
               _key AS [Key], _code_int AS CodeInt, _code_string AS CodeString,
               _code_guid AS CodeGuid, _note AS Note, _hash AS Hash
        FROM _users WHERE LOWER(_email) = LOWER(@p0) AND _enabled = 1
        """;
    
    public string Users_Insert() =>
        """
        INSERT INTO _users (_id, _login, _password, _name, _phone, _email, _enabled,
                           _date_register, _date_dismiss, _key, _code_int, _code_string,
                           _code_guid, _note, _hash)
        VALUES (@p0, @p1, @p2, @p3, @p4, @p5, @p6, @p7, @p8, @p9, @p10, @p11, @p12, @p13, @p14)
        """;
    
    public string Users_Update() =>
        """
        UPDATE _users SET _login = @p0, _name = @p1, _phone = @p2, _email = @p3, _enabled = @p4,
                         _date_dismiss = @p5, _key = @p6, _code_int = @p7, _code_string = @p8,
                         _code_guid = @p9, _note = @p10, _hash = @p11
        WHERE _id = @p12
        """;
    
    // _login is immutable (Postgres trigger contract; keep MSSql parity). Tombstone via _name only.
    public string Users_SoftDelete() =>
        "UPDATE _users SET _name = @p0, _enabled = @p1, _date_dismiss = @p2 WHERE _id = @p3";
    
    public string Users_UpdatePassword() =>
        "UPDATE _users SET _password = @p0 WHERE _id = @p1";
    
    public string Users_UpdateStatus() =>
        "UPDATE _users SET _enabled = @p0, _date_dismiss = @p1 WHERE _id = @p2";
    
    public string Users_ExistsByLogin() =>
        "SELECT _id FROM _users WHERE _login = @p0";
    
    public string Users_ExistsByLoginExcluding() =>
        "SELECT _id FROM _users WHERE _login = @p0 AND _id != @p1";
    
    public string Users_ExistsByEmail() =>
        "SELECT TOP 1 _id FROM _users WHERE _email = @p0";
    
    public string Users_Count() =>
        "SELECT COUNT(*) FROM _users";
    
    public string Users_CountEnabled() =>
        "SELECT COUNT(*) FROM _users WHERE _enabled = 1";
    
    public string Users_SelectConfigurationId() =>
        "SELECT _id_configuration FROM _users WHERE _id = @p0";
    
    public string Users_UpdateConfiguration() =>
        "UPDATE _users SET _id_configuration = @p0 WHERE _id = @p1";
    
    public string Roles_SelectIdByName() =>
        "SELECT _id AS Id FROM _roles WHERE _name = @p0";
    
    public string Roles_ExistsById() =>
        "SELECT _id FROM _roles WHERE _id = @p0";
    
    // ============================================================
    // === SCHEMES SQL ===
    // ============================================================
    
    public string Schemes_SelectByName() =>
        "SELECT _id, _name, _alias, _name_space, _structure_hash, _tags, _type FROM _schemes WHERE _name = @p0";
    
    public string Schemes_SelectById() =>
        "SELECT _id, _name, _alias, _name_space, _structure_hash, _tags, _type FROM _schemes WHERE _id = @p0";
    
    public string Schemes_SelectAll() =>
        "SELECT _id, _name, _alias, _name_space, _structure_hash, _tags, _type FROM _schemes";
    
    public string Schemes_Insert() =>
        "INSERT INTO _schemes (_id, _name, _alias, _type) VALUES (@p0, @p1, @p2, @p3)";

    // T-SQL has no ON CONFLICT. UPDLOCK+HOLDLOCK on the probe is what makes this safe: without them
    // READ COMMITTED lets two sessions both see "not exists" and the loser still gets 2627.
    public string Schemes_InsertIfAbsent() =>
        "INSERT INTO _schemes (_id, _name, _alias, _type, _name_space) " +
        "SELECT @p0, @p1, @p2, @p3, @p4 " +
        "WHERE NOT EXISTS (SELECT 1 FROM _schemes WITH (UPDLOCK, HOLDLOCK) WHERE _name = @p1)";

    public string Schemes_UpdateHash() =>
        "UPDATE _schemes SET _structure_hash = @p0 WHERE _id = @p1";

    public string Schemes_UpdateName() =>
        "UPDATE _schemes SET _name = @p0 WHERE _id = @p1";

    public string Schemes_UpdateAlias() =>
        "UPDATE _schemes SET _alias = @p0 WHERE _id = @p1";

    public string Schemes_UpdateNameSpace() =>
        "UPDATE _schemes SET _name_space = @p0 WHERE _id = @p1";
    
    public string Schemes_SelectHashById() =>
        "SELECT _structure_hash FROM _schemes WHERE _id = @p0";
    
    public string Schemes_ExistsByName() =>
        "SELECT TOP 1 _id FROM _schemes WHERE _name = @p0";
    
    public string Schemes_SelectObjectByName() =>
        "SELECT _id, _name, _alias, _name_space, _structure_hash, _tags, _type FROM _schemes WHERE _name = @p0 AND _type = @p1";
    
    public string Schemes_InsertObject() =>
        "INSERT INTO _schemes (_id, _name, _type) VALUES (@p0, @p1, @p2)";

    public string Schemes_InsertObjectIfAbsent() =>
        "INSERT INTO _schemes (_id, _name, _type) " +
        "SELECT @p0, @p1, @p2 " +
        "WHERE NOT EXISTS (SELECT 1 FROM _schemes WITH (UPDLOCK, HOLDLOCK) WHERE _name = @p1)";
    
    // ============================================================
    // === STRUCTURES SQL ===
    // ============================================================
    
    public string Structures_SelectByScheme() =>
        """
        SELECT _id, _id_parent, _id_scheme, _id_override, _id_type, _id_list,
               _name, _alias, _order, _readonly, _allow_not_null, 
               _collection_type, _key_type, _is_compress, _store_null,
               _unique, _unique_version, _unique_scope, _lazy, _tags,
               _default_value, _default_editor
        FROM _structures WHERE _id_scheme = @p0
        """;
    
    public string Structures_SelectBySchemeShort() =>
        "SELECT _id, _id_parent, _id_scheme, _id_type, _name, _order, _collection_type, _key_type, _allow_not_null, _store_null, _unique, _unique_scope, _lazy FROM _structures WHERE _id_scheme = @p0";
    
    public string Structures_SelectBySchemeCacheable() =>
        """
        SELECT _id, _id_parent, _id_scheme, _id_type, _name, _alias, _order,
               _readonly, _allow_not_null, _collection_type, _key_type,
               _unique, _unique_version, _unique_scope, _lazy
        FROM _structures WHERE _id_scheme = @p0
        """;
    
    public string Structures_Insert() =>
        """
        INSERT INTO _structures (_id, _id_scheme, _id_parent, _name, _alias, _id_type, _allow_not_null, _collection_type, _key_type, _order, _lazy)
        VALUES (@p0, @p1, @p2, @p3, @p4, @p5, @p6, @p7, @p8, @p9, @p10)
        """;
    
    public string Structures_UpdateType() =>
        "UPDATE _structures SET _id_type = @p0 WHERE _id = @p1";
    
    public string Structures_UpdateCollectionType() =>
        "UPDATE _structures SET _collection_type = @p0 WHERE _id = @p1";
    
    public string Structures_UpdateKeyType() =>
        "UPDATE _structures SET _key_type = @p0 WHERE _id = @p1";
    
    public string Structures_UpdateAlias() =>
        "UPDATE _structures SET _alias = @p0 WHERE _id = @p1";
    
    public string Structures_UpdateAllowNotNull() =>
        "UPDATE _structures SET _allow_not_null = @p0 WHERE _id = @p1";

    public string Structures_UpdateLazy() =>
        "UPDATE _structures SET _lazy = @p0 WHERE _id = @p1";

    public string Session_SetLazyRefs() =>
        "EXEC sp_set_session_context @key = N'redb.lazy_refs', @value = @p0";

    public string Structures_UpdateUnique() =>
        "UPDATE _structures SET _unique = @p0, _unique_version = @p1, _unique_scope = @p2 WHERE _id = @p3";

    public string Structures_UpdateTags() =>
        "UPDATE _structures SET _tags = @p0 WHERE _id = @p1";

    public string Schemes_UpdateTags() =>
        "UPDATE _schemes SET _tags = @p0 WHERE _id = @p1";

    public string Structures_SelectById() =>
        """
        SELECT _id, _id_parent, _id_scheme, _id_override, _id_type, _id_list,
               _name, _alias, _order, _readonly, _allow_not_null, 
               _collection_type, _key_type, _is_compress, _store_null,
               _unique, _unique_version, _unique_scope, _lazy, _tags,
               _default_value, _default_editor
        FROM _structures WHERE _id = @p0
        """;

    // Keyable rows only (root scalars and S2 nested scalars - never collection elements, which
    // carry _array_index), live objects only: the trash (-10) released its keys and must not get
    // them back from a recompute.
    public string Values_SelectRootScalarsByStructure() =>
        """
        SELECT v._id as Id, v._id_structure as IdStructure, v._id_object as IdObject,
               v._String as String, v._Long as Long, v._Guid as Guid, v._Double as [Double],
               v._DateTimeOffset as DateTimeOffset, v._Boolean as Boolean, v._ByteArray as ByteArray,
               v._Numeric as [Numeric], v._unique as [Unique]
        FROM _values v
        INNER JOIN _objects o ON o._id = v._id_object AND o._id_scheme <> -10
        WHERE v._id_structure = @p0 AND v._array_index IS NULL
        ORDER BY v._id
        """;

    public string Values_SelectElementRowsByStructure() =>
        """
        SELECT v._id as Id, v._id_structure as IdStructure, v._id_object as IdObject,
               v._String as String, v._Long as Long, v._Guid as Guid, v._Double as [Double],
               v._DateTimeOffset as DateTimeOffset, v._Boolean as Boolean, v._ByteArray as ByteArray,
               v._Numeric as [Numeric], v._ListItem as ListItem, v._Object as Object,
               v._array_parent_id as ArrayParentId, v._unique as [Unique]
        FROM _values v
        INNER JOIN _objects o ON o._id = v._id_object AND o._id_scheme <> -10
        WHERE v._id_structure = @p0 AND v._array_index IS NOT NULL
        ORDER BY v._id
        """;

    public string Values_UpdateUnique() =>
        "UPDATE _values SET _unique = @p0 WHERE _id = @p1";

    public string Values_ClearUniqueByStructure() =>
        "UPDATE _values SET _unique = NULL WHERE _id_structure = @p0 AND _unique IS NOT NULL";

    public string Values_ExistsByStructure() =>
        "SELECT CASE WHEN EXISTS (SELECT 1 FROM _values WHERE _id_structure = @p0) THEN 1 ELSE 0 END";

    // No positional filter: UIX__values__structure_unique guarantees at most one row per
    // (structure, key) across root, nested and element rows alike.
    public string Values_SelectObjectIdByUnique() =>
        "SELECT _id_object FROM _values WHERE _id_structure = @p0 AND _unique = @p1";

    public string Values_ExistsUnhashedByStructure(string typedColumn) =>
        $"""
        SELECT TOP 1 1 FROM _values v
        INNER JOIN _objects o ON o._id = v._id_object AND o._id_scheme <> -10
        WHERE v._id_structure = @p0 AND v._unique IS NULL AND v.{typedColumn} IS NOT NULL
          AND v._array_index IS NULL
        """;

    public string Values_SelectByStructure() =>
        """
        SELECT v._id as Id, v._id_structure as IdStructure, v._id_object as IdObject,
               v._String as String, v._Long as Long, v._Guid as Guid, v._Double as [Double],
               v._DateTimeOffset as DateTimeOffset, v._Boolean as Boolean, v._ByteArray as ByteArray,
               v._Numeric as [Numeric], v._array_parent_id as ArrayParentId, v._array_index as ArrayIndex
        FROM _values v WHERE v._id_structure = @p0
        """;

    public string Values_SetByteArrayScalar() =>
        "UPDATE _values SET _ByteArray = CAST(@p0 AS VARBINARY(MAX)), _Guid = NULL, _Long = NULL WHERE _id = @p1";

    public string Values_DeleteByteArrayElements() =>
        "DELETE FROM _values WHERE _id_structure = @p0 AND _array_parent_id IN (SELECT _id FROM _values WHERE _id_structure = @p0)";
    
    public string Structures_DeleteByIds(IEnumerable<long> ids) =>
        $"DELETE FROM _structures WHERE _id IN ({string.Join(",", ids)})";

    // === SCHEMA LOCK ===
    // Not part of ISqlDialect: the lock runs on a connection of its own (RedbService.OpenSchemaLockAsync), in master
    // or, on Azure SQL Database, in the database itself.

    /// <summary>
    /// One attempt at the exclusive application lock of the schema, owned by the session, with no wait; returns the
    /// result code of sp_getapplock (0 or 1 granted, -1 held elsewhere). Params: @p0 = resource name.
    /// </summary>
    public string SchemaLock_TryAcquire() =>
        "DECLARE @result int; " +
        "EXEC @result = sp_getapplock @Resource = @p0, @LockMode = 'Exclusive', @LockOwner = 'Session', @LockTimeout = 0; " +
        "SELECT @result;";

    /// <summary>Releases the application lock of the schema. Params: @p0 = resource name.</summary>
    public string SchemaLock_Release() =>
        "EXEC sp_releaseapplock @Resource = @p0, @LockOwner = 'Session'";

    /// <summary>SERVERPROPERTY('EngineEdition') as int (5 = Azure SQL Database). No params.</summary>
    public string Server_EngineEdition() =>
        "SELECT CAST(SERVERPROPERTY('EngineEdition') AS int)";

    /// <summary>The name of the current database. No params.</summary>
    public string Server_CurrentDatabase() =>
        "SELECT DB_NAME()";

    // === ROOT STRUCTURE KEY ===
    // The UNIQUE constraint IX__structures counts NULLs as equal on SQL Server: a root field cannot be written twice,
    // and no separate key is needed. Only the null of Structures_RootKeyExists is asked; the rest is never reached.

    private const string RootKeyNotApplicable =
        "SQL Server needs no unique key of root structures: IX__structures counts NULL parents as equal.";

    public string? Structures_RootKeyExists() => null;

    public string Structures_CreateRootKey() => throw new NotSupportedException(RootKeyNotApplicable);

    public string Structures_SelectRootDuplicates() => throw new NotSupportedException(RootKeyNotApplicable);

    public string? Structures_LockSubtree() => throw new NotSupportedException(RootKeyNotApplicable);

    public string Structures_SubtreeIsReferenced(bool withMigrations) => throw new NotSupportedException(RootKeyNotApplicable);

    public string Structures_DeleteSubtreeMetadataCache() => throw new NotSupportedException(RootKeyNotApplicable);

    public string Structures_DeleteById() =>
        "DELETE FROM _structures WHERE _id = @p0";

    public string Schemes_CountMetadataCache() =>
        "SELECT CAST(COUNT(*) AS BIGINT) FROM _scheme_metadata_cache WHERE _scheme_id = @p0";
    
    // ============================================================
    // === TYPES SQL ===
    // ============================================================
    
    public string Types_SelectByName() =>
        "SELECT _id, _name FROM _types WHERE _name = @p0";
    
    public string Types_SelectAll() =>
        "SELECT _id AS Id, _name AS Name, _db_type AS DbType, _type AS Type1 FROM _types";
    
    // ============================================================
    // === SCHEME FUNCTIONS (MSSQL stored procedures) ===
    // ============================================================
    
    /// <summary>
    /// Sync metadata cache for scheme. Uses MSSQL stored procedure.
    /// </summary>
    public string Schemes_SyncMetadataCache() =>
        "EXEC dbo.sync_metadata_cache_for_scheme @p0";
    
    public string Schemes_MigrateStructureType() =>
        "EXEC dbo.migrate_structure_type @p0, @p1, @p2, @p3";
    
    public string Schemes_GetStructureTree() =>
        "SELECT dbo.get_scheme_structure_tree(@p0)";
    
    // ============================================================
    // === TREE SQL ===
    // ============================================================
    
    public string Tree_GetObjectJson() =>
        "SELECT dbo.get_object_json(@p0, @p1)";
    
    public string Tree_SelectChildrenJson() =>
        """
        SELECT dbo.get_object_json(o._id, 1) as json_data 
        FROM _objects o 
        WHERE o._id_parent = @p0 AND o._id_scheme = @p1
        """;
    
    public string Tree_SelectPolymorphicChildren() =>
        """
        SELECT o._id as ObjectId, o._id_scheme as SchemeId, dbo.get_object_json(o._id, 1) as JsonData
        FROM _objects o 
        WHERE o._id_parent = @p0
        ORDER BY o._name, o._id
        """;

    public string Tree_SelectChildrenIds() =>
        "SELECT o._id FROM _objects o WHERE o._id_parent = @p0 ORDER BY o._name, o._id";

    public string Tree_SelectSchemeAndJson() =>
        """
        SELECT o._id_scheme as SchemeId, dbo.get_object_json(o._id, 1) as JsonData
        FROM _objects o WHERE o._id = @p0
        """;
    
    public string Tree_SelectChildrenBySchemeBase() =>
        """
        SELECT _id as Id, _id_parent as IdParent, _id_scheme as IdScheme, _name as Name, 
               _id_owner as IdOwner, _id_who_change as IdWhoChange,
               _date_create as DateCreate, _date_modify as DateModify, 
               _date_begin as DateBegin, _date_complete as DateComplete,
               _key as [Key], _value_long as ValueLong, _value_string as ValueString, 
               _value_guid as ValueGuid, _value_bool as ValueBool, _value_double as ValueDouble, 
               _value_numeric as ValueNumeric, _value_datetime as ValueDatetime, 
               _value_bytes as ValueBytes, _note as Note, _hash as Hash, _value_unique as ValueUnique
        FROM _objects 
        WHERE _id_parent = @p0 AND _id_scheme = @p1
        ORDER BY _name, _id
        """;
    
    public string Tree_SelectChildrenBase() =>
        """
        SELECT _id as Id, _id_parent as IdParent, _id_scheme as IdScheme, _name as Name, 
               _id_owner as IdOwner, _id_who_change as IdWhoChange,
               _date_create as DateCreate, _date_modify as DateModify, 
               _date_begin as DateBegin, _date_complete as DateComplete,
               _key as [Key], _value_long as ValueLong, _value_string as ValueString, 
               _value_guid as ValueGuid, _value_bool as ValueBool, _value_double as ValueDouble, 
               _value_numeric as ValueNumeric, _value_datetime as ValueDatetime, 
               _value_bytes as ValueBytes, _note as Note, _hash as Hash, _value_unique as ValueUnique
        FROM _objects 
        WHERE _id_parent = @p0
        ORDER BY _name, _id
        """;
    
    public string Tree_ObjectExists() =>
        "SELECT TOP 1 _id FROM _objects WHERE _id = @p0";
    
    public string Tree_SelectParentId() =>
        "SELECT _id_parent FROM _objects WHERE _id = @p0";
    
    public string Tree_UpdateParent() =>
        // _hash = NULL: the parent is part of the object hash and this update bypasses the save
        // path - a cached copy must not keep answering with the old parent.
        "UPDATE _objects SET _id_parent = @p0, _date_modify = @p1, _id_who_change = @p2, _hash = NULL WHERE _id = @p3";
    
    public string Tree_DeleteValuesByObjectIds() =>
        "DELETE FROM _values WHERE _id_object IN (SELECT CAST(value AS BIGINT) FROM STRING_SPLIT(@p0, ','))";
    
    // The cascade procedure locks the rows it deletes and counts only those: the INSTEAD OF trigger of a plain DELETE
    // reports the rows the statement qualified, one another session deleted meanwhile included.
    public string Tree_DeleteObjectsByIds() =>
        "EXEC dbo.delete_objects_cascade @p0";

    // MAXRECURSION 0: the depth parameter bounds the walk, which may go past the default of 100 levels.
    public string Tree_SelectSubtreeRows() =>
        """
        WITH sub AS (
            SELECT o._id, o._id_parent, o._id_scheme, o._name, 1 AS depth
            FROM _objects o
            WHERE o._id_parent = @p0 AND (@p1 IS NULL OR o._id_scheme = @p1)
            UNION ALL
            SELECT o._id, o._id_parent, o._id_scheme, o._name, s.depth + 1
            FROM _objects o
            JOIN sub s ON o._id_parent = s._id
            WHERE s.depth < @p2 AND (@p1 IS NULL OR o._id_scheme = @p1)
        )
        SELECT _id AS Id, _id_parent AS IdParent, _id_scheme AS IdScheme, depth AS Depth
        FROM sub
        ORDER BY _name, _id
        OPTION (MAXRECURSION 0)
        """;

    public string Tree_SelectAncestorRows() =>
        """
        WITH up AS (
            SELECT o._id, o._id_parent, o._id_scheme, 0 AS depth
            FROM _objects o
            WHERE o._id = @p0
            UNION ALL
            SELECT o._id, o._id_parent, o._id_scheme, u.depth + 1
            FROM _objects o
            JOIN up u ON o._id = u._id_parent
            WHERE u.depth < @p1
        )
        SELECT _id AS Id, _id_parent AS IdParent, _id_scheme AS IdScheme, depth AS Depth
        FROM up
        ORDER BY depth
        OPTION (MAXRECURSION 0)
        """;

    // MAXRECURSION 0: the depth parameter bounds the walk; the default of 100 levels failed on a deeper tree.
    public string Tree_SelectIdsWithAncestors() =>
        """
        WITH up AS (
            SELECT o._id, o._id_parent, 0 AS depth
            FROM _objects o
            WHERE o._id IN (SELECT CAST(value AS BIGINT) FROM STRING_SPLIT(@p0, ','))
            UNION ALL
            SELECT o._id, o._id_parent, u.depth + 1
            FROM _objects o
            JOIN up u ON o._id = u._id_parent
            WHERE u.depth < @p1
        )
        SELECT DISTINCT _id FROM up
        OPTION (MAXRECURSION 0)
        """;
    
    // ============================================================
    // === OBJECT STORAGE SQL ===
    // ============================================================
    
    public string ObjectStorage_SelectObjectById() =>
        """
        SELECT _id as Id, _id_scheme as IdScheme, _hash as Hash, _name as Name, 
               _id_parent as IdParent, _id_owner as IdOwner, _id_who_change as IdWhoChange,
               _date_create as DateCreate, _date_modify as DateModify, 
               _date_begin as DateBegin, _date_complete as DateComplete,
               _key as [Key], _value_long as ValueLong, _value_string as ValueString, 
               _value_guid as ValueGuid, _value_bool as ValueBool, _value_double as ValueDouble, 
               _value_numeric as ValueNumeric, _value_datetime as ValueDatetime, 
               _value_bytes as ValueBytes, _note as Note, _value_unique as ValueUnique
        FROM _objects WHERE _id = @p0
        """;
    
    public string ObjectStorage_SelectIdHash() =>
        "SELECT _id as Id, _hash as Hash FROM _objects WHERE _id = @p0";

    public string ObjectStorage_SelectIdBySchemeValueUnique() =>
        "SELECT _id FROM _objects WHERE _id_scheme = @p0 AND _value_unique = @p1";

    // P7: an in-batch key exchange releases before it takes - inside the batch transaction.
    public string ObjectStorage_ClearValueUniqueByIds(IEnumerable<long> ids) =>
        $"UPDATE _objects SET _value_unique = NULL WHERE _value_unique IS NOT NULL AND _id IN ({string.Join(",", ids)})";

    public string Values_ClearUniqueByValueIds(IEnumerable<long> ids) =>
        $"UPDATE _values SET _unique = NULL WHERE _unique IS NOT NULL AND _id IN ({string.Join(",", ids)})";
    
    public string ObjectStorage_SelectIdHashScheme() =>
        "SELECT _id as Id, _hash as Hash, _id_scheme as IdScheme FROM _objects WHERE _id = @p0";
    
    public string ObjectStorage_SelectObjectsByIds() =>
        """
        SELECT _id as Id, _id_scheme as IdScheme, _id_parent as IdParent, _id_owner as IdOwner,
               _id_who_change as IdWhoChange, _name as Name, _hash as Hash,
               _date_create as DateCreate, _date_modify as DateModify, _date_begin as DateBegin,
               _date_complete as DateComplete, _key as [Key], _note as Note,
               _value_long as ValueLong, _value_string as ValueString, _value_guid as ValueGuid,
               _value_bool as ValueBool, _value_double as ValueDouble, _value_numeric as ValueNumeric,
               _value_datetime as ValueDatetime, _value_bytes as ValueBytes, _value_unique as ValueUnique
        FROM _objects WHERE _id IN (SELECT CAST(value AS BIGINT) FROM STRING_SPLIT(@p0, ','))
        """;
    
    public string ObjectStorage_DeleteById() =>
        "EXEC dbo.delete_object_cascade @p0";
    
    public string ObjectStorage_DeleteByIds() =>
        "EXEC dbo.delete_objects_cascade @p0";
    
    public string ObjectStorage_InsertObject() => """
        INSERT INTO _objects (
            _id, _id_scheme, _name, _note, _date_create, _date_modify,
            _id_owner, _id_who_change, _id_parent, _hash,
            _value_string, _value_long, _value_guid, _value_bool,
            _value_double, _value_numeric, _value_datetime, _value_bytes,
            _key, _date_begin, _date_complete, _value_unique
        ) VALUES (@p0, @p1, @p2, @p3, @p4, @p5, @p6, @p7, @p8, @p9, @p10, @p11, @p12, @p13, @p14, @p15, @p16, CAST(@p17 AS VARBINARY(MAX)), @p18, @p19, @p20, @p21)
        """;
    
    public string ObjectStorage_UpdateObject() => """
        UPDATE _objects SET 
            _name = @p0, _note = @p1, _date_modify = @p2, _id_who_change = @p3, _hash = @p4,
            _value_string = @p5, _value_long = @p6, _value_guid = @p7, _value_bool = @p8,
            _value_double = @p9, _value_numeric = @p10, _value_datetime = @p11, _value_bytes = CAST(@p12 AS VARBINARY(MAX)),
            _key = @p13, _date_begin = @p14, _date_complete = @p15, _value_unique = @p16
        WHERE _id = @p17
        """;
    
    public string ObjectStorage_DeleteValuesByObjectId() =>
        "DELETE FROM _values WHERE _id_object = @p0";
    
    public string ObjectStorage_GetObjectJson() =>
        "SELECT dbo.get_object_json(@p0, @p1)";
    
    /// <summary>
    /// Bulk get object JSON. Uses function call directly in SELECT.
    /// </summary>
    public string ObjectStorage_GetObjectsJsonBulk() =>
        """
        SELECT dbo.get_object_json(CAST(value AS BIGINT), @p1) as JsonData 
        FROM STRING_SPLIT(@p0, ',')
        """;
    
    public string ObjectStorage_SelectStructuresWithMetadata() =>
        """
        SELECT s._id as Id, s._id_parent as IdParent, s._name as Name, 
               COALESCE(t._db_type, 'String') as DbType,
               s._collection_type as CollectionType, s._key_type as KeyType, 
               COALESCE(s._store_null, 0) as StoreNull,
               COALESCE(s._unique, 0) as [Unique],
               s._unique_scope as UniqueScope,
               COALESCE(t._type, 'string') as TypeSemantic
        FROM _structures s
        LEFT JOIN _types t ON s._id_type = t._id
        WHERE s._id_scheme = @p0
        """;
    
    public string ObjectStorage_SelectTypeById() =>
        "SELECT _id as Id, _name as Name, _db_type as DbType, _type as Type1 FROM _types WHERE _id = @p0";
    
    public string ObjectStorage_CheckObjectExists() =>
        "SELECT TOP 1 _id FROM _objects WHERE _id = @p0";
    
    public string ObjectStorage_SelectSchemeById() =>
        "SELECT _id as Id, _name as Name FROM _schemes WHERE _id = @p0";
    
    public string ObjectStorage_SelectValuesForObjects() =>
        """
        SELECT _id as Id, _id_structure as IdStructure, _id_object as IdObject, 
               _string as String, _long as Long, _guid as Guid, [_Double] as [Double],
               _datetimeoffset as DateTimeOffset, _boolean as Boolean, _bytearray as ByteArray,
               _numeric as Numeric, _listitem as ListItem, _object as Object,
               _array_parent_id as ArrayParentId, _array_index as ArrayIndex
        FROM _values 
        WHERE _id_object IN (SELECT CAST(value AS BIGINT) FROM STRING_SPLIT(@p0, ','))
        """;
    
    public string ObjectStorage_SelectSchemeIdsForObjects() =>
        "SELECT _id as ObjectId, _id_scheme as SchemeId FROM _objects WHERE _id IN (SELECT CAST(value AS BIGINT) FROM STRING_SPLIT(@p0, ','))";
    
    public string ObjectStorage_SelectValueById() =>
        """
        SELECT _id as Id, _id_structure as IdStructure, _id_object as IdObject,
               _string as String, _long as Long, _guid as Guid, [_Double] as [Double],
               _datetimeoffset as DateTimeOffset, _boolean as Boolean, _bytearray as ByteArray,
               _numeric as Numeric, _listitem as ListItem, _object as Object,
               _array_parent_id as ArrayParentId, _array_index as ArrayIndex
        FROM _values WHERE _id = @p0
        """;
    
    public string ObjectStorage_SelectAllTypes() =>
        "SELECT _id as Id, _name as Name, _db_type as DbType, _type as Type1 FROM _types";
    
    public string ObjectStorage_SelectExistingIds() =>
        "SELECT _id as Id FROM _objects WHERE _id IN (SELECT CAST(value AS BIGINT) FROM STRING_SPLIT(@p0, ','))";

    public string ObjectStorage_SelectExistingCreateDates() =>
        "SELECT _id as Id, _date_create as DateCreate FROM _objects WHERE _id IN (SELECT CAST(value AS BIGINT) FROM STRING_SPLIT(@p0, ','))";

    public string ObjectStorage_SelectIdHashPairs() =>
        "SELECT _id as Id, _hash as Hash FROM _objects WHERE _id IN (SELECT CAST(value AS BIGINT) FROM STRING_SPLIT(@p0, ','))";
    
    public string ObjectStorage_SelectSchemesByIds() =>
        """
        SELECT _id as Id, _name as Name, _alias as Alias, _name_space as NameSpace, 
               _structure_hash as StructureHash, _type as Type 
        FROM _schemes WHERE _id IN (SELECT CAST(value AS BIGINT) FROM STRING_SPLIT(@p0, ','))
        """;
    
    // FORCESEEK: STRING_SPLIT has a fixed row estimate, and with it the optimizer could read PK__objects as a range,
    // taking U locks on (and waiting for) rows of concurrent writers the save never names - a deadlock between
    // writers of disjoint objects. A seek per id locks exactly the named rows.
    public string ObjectStorage_LockObjectsForUpdate() =>
        "SELECT _id FROM _objects WITH (UPDLOCK, ROWLOCK, FORCESEEK) WHERE _id IN (SELECT CAST(value AS BIGINT) FROM STRING_SPLIT(@p0, ',')) ORDER BY _id";
    
    public string ObjectStorage_SelectSchemeIdByObjectId() =>
        "SELECT _id_scheme FROM _objects WHERE _id = @p0";
    
    // ============================================================
    // === LIST SQL ===
    // ============================================================
    
    public string Lists_SelectById() =>
        "SELECT _id, _name, _alias FROM _lists WHERE _id = @p0";
    
    public string Lists_SelectByName() =>
        "SELECT _id, _name, _alias FROM _lists WHERE _name = @p0";
    
    public string Lists_SelectAll() =>
        "SELECT _id, _name, _alias FROM _lists ORDER BY _name";
    
    public string Lists_Insert() =>
        "INSERT INTO _lists (_id, _name, _alias) VALUES (@p0, @p1, @p2)";
    
    public string Lists_Update() =>
        "UPDATE _lists SET _name = @p0, _alias = @p1 WHERE _id = @p2";
    
    public string Lists_Delete() =>
        "DELETE FROM _lists WHERE _id = @p0";
    
    public string Lists_IsUsedInStructures() =>
        "SELECT TOP 1 _id FROM _structures WHERE _id_list = @p0";
    
    // ============================================================
    // === LIST ITEMS SQL ===
    // ============================================================
    
    public string ListItems_SelectById() =>
        "SELECT _id, _id_list, _value, _alias, _id_object FROM _list_items WHERE _id = @p0";

    public string ListItems_SelectByIds() =>
        "SELECT _id, _id_list, _value, _alias, _id_object FROM _list_items WHERE _id IN (SELECT CAST(value AS BIGINT) FROM STRING_SPLIT(@p0, ','))";
    
    public string ListItems_SelectByListId() =>
        "SELECT _id, _id_list, _value, _alias, _id_object FROM _list_items WHERE _id_list = @p0 ORDER BY _value";
    
    public string ListItems_SelectByListIdAndValue() =>
        "SELECT _id, _id_list, _value, _alias, _id_object FROM _list_items WHERE _id_list = @p0 AND _value = @p1";
    
    public string ListItems_Insert() =>
        "INSERT INTO _list_items (_id, _id_list, _value, _alias, _id_object) VALUES (@p0, @p1, @p2, @p3, @p4)";
    
    public string ListItems_UpdateAliasAndObject() =>
        "UPDATE _list_items SET _alias = @p0, _id_object = @p1 WHERE _id = @p2";
    
    public string ListItems_Update() =>
        "UPDATE _list_items SET _value = @p0, _alias = @p1, _id_object = @p2 WHERE _id = @p3";
    
    public string ListItems_Delete() =>
        "DELETE FROM _list_items WHERE _id = @p0";
    
    public string ListItems_SelectByObjectId() =>
        "SELECT _id, _id_list, _value, _alias, _id_object FROM _list_items WHERE _id_object = @p0";
    
    // ============================================================
    // === MAINTENANCE SQL ===
    // ============================================================

    public string Maintenance_Analyze(int analysisLimit) => "EXEC sp_updatestats";

    // sys.dm_db_index_usage_stats resets on server restart and holds rows only for indexes
    // touched since - hence the LEFT JOIN and nullable counters. Heap rows (index_id 0) are
    // not indexes and are excluded.
    public string Maintenance_SelectIndexStats() => IndexStatsSql(withUsage: true);

    // The DMV needs VIEW SERVER STATE (VIEW SERVER PERFORMANCE STATE on SQL Server 2022); a
    // database owner without it gets this form: the same indexes and sizes, usage counters null.
    public string Maintenance_SelectIndexStatsNoSize() => IndexStatsSql(withUsage: false);

    private static string IndexStatsSql(bool withUsage)
    {
        var usage = withUsage
            ? """
              CAST(MAX(u.user_seeks) AS bigint)          AS [Seeks],
                     CAST(MAX(u.user_scans) + MAX(u.user_lookups) AS bigint) AS [Scans],
                     CAST(MAX(u.user_updates) AS bigint)        AS [Updates],
                     CASE WHEN MAX(u.last_user_seek) >= ISNULL(MAX(u.last_user_scan), '19000101')
                          THEN MAX(u.last_user_seek) ELSE MAX(u.last_user_scan) END AS [LastUsed]
              """
            : """
              CAST(NULL AS bigint)                       AS [Seeks],
                     CAST(NULL AS bigint)                       AS [Scans],
                     CAST(NULL AS bigint)                       AS [Updates],
                     CAST(NULL AS datetime)                     AS [LastUsed]
              """;
        var usageJoin = withUsage
            ? """
              LEFT JOIN sys.dm_db_index_usage_stats u
                         ON u.object_id = i.object_id AND u.index_id = i.index_id AND u.database_id = DB_ID()
              """
            : "";
        return $$"""
        SELECT SCHEMA_NAME(t.schema_id)                   AS [Schema],
               t.name                                     AS [Table],
               i.name                                     AS [Name],
               i.is_unique                                AS [IsUnique],
               (SELECT STRING_AGG(col.name, ',') WITHIN GROUP (ORDER BY ic.key_ordinal)
                  FROM sys.index_columns ic
                  JOIN sys.columns col ON col.object_id = ic.object_id AND col.column_id = ic.column_id
                 WHERE ic.object_id = i.object_id AND ic.index_id = i.index_id
                   AND ic.is_included_column = 0)         AS [ColumnsCsv],
               (SELECT STRING_AGG(col.name, ',') WITHIN GROUP (ORDER BY ic.index_column_id)
                  FROM sys.index_columns ic
                  JOIN sys.columns col ON col.object_id = ic.object_id AND col.column_id = ic.column_id
                 WHERE ic.object_id = i.object_id AND ic.index_id = i.index_id
                   AND ic.is_included_column = 1)         AS [IncludedColumnsCsv],
               i.is_primary_key                           AS [IsPrimaryKey],
               i.is_unique_constraint                     AS [IsUniqueConstraint],
               CAST(CASE WHEN i.type = 1 THEN 1 ELSE 0 END AS bit) AS [IsClustered],
               CAST(CASE WHEN EXISTS (
                       SELECT 1 FROM sys.foreign_keys fk
                       WHERE fk.parent_object_id = i.object_id
                         AND NOT EXISTS (
                             SELECT 1 FROM sys.foreign_key_columns fkc
                             WHERE fkc.constraint_object_id = fk.object_id
                               AND fkc.parent_column_id NOT IN (
                                   SELECT ic.column_id FROM sys.index_columns ic
                                   WHERE ic.object_id = i.object_id AND ic.index_id = i.index_id
                                     AND ic.is_included_column = 0))
                   ) THEN 1 ELSE 0 END AS bit)            AS [BacksForeignKey],
               CAST(SUM(a.used_pages) * 8 * 1024 AS bigint) AS [SizeBytes],
               CAST(MAX(p.rows) AS bigint)                AS [EstimatedRows],
               {{usage}}
        FROM sys.indexes i
        JOIN sys.tables t     ON t.object_id = i.object_id
        JOIN sys.partitions p ON p.object_id = i.object_id AND p.index_id = i.index_id
        JOIN sys.allocation_units a ON a.container_id = p.partition_id
        {{usageJoin}}
        WHERE i.index_id > 0 AND t.is_ms_shipped = 0
        GROUP BY t.schema_id, t.name, i.name, i.is_unique, i.is_primary_key, i.is_unique_constraint,
                 i.type, i.object_id, i.index_id
        ORDER BY t.name, i.name
        """;
    }

    public string Maintenance_AnalyzeTable(string? schema, string table, int analysisLimit)
        => $"UPDATE STATISTICS {QuoteIdentifier(schema ?? "dbo")}.{QuoteIdentifier(table)}";

    public string Maintenance_SelectTableExists() =>
        """
        SELECT COUNT(*) FROM sys.tables t
        WHERE t.name = @p0 AND SCHEMA_NAME(t.schema_id) = ISNULL(@p1, 'dbo') AND t.is_ms_shipped = 0
        """;

    public string Maintenance_SelectTableStats() =>
        """
        SELECT SCHEMA_NAME(t.schema_id)                   AS [Schema],
               t.name                                     AS [Table],
               CAST(SUM(CASE WHEN p.index_id IN (0, 1) THEN p.row_count ELSE 0 END) AS bigint) AS [EstimatedRows],
               CAST(SUM(CASE WHEN p.index_id IN (0, 1) THEN p.used_page_count ELSE 0 END) * 8 * 1024 AS bigint) AS [DataSizeBytes],
               CAST(SUM(CASE WHEN p.index_id NOT IN (0, 1) THEN p.used_page_count ELSE 0 END) * 8 * 1024 AS bigint) AS [IndexesSizeBytes],
               NULL                                       AS [DeadRows],
               (SELECT MAX(COALESCE(sp.last_updated, STATS_DATE(s.object_id, s.stats_id)))
                  FROM sys.stats s OUTER APPLY sys.dm_db_stats_properties(s.object_id, s.stats_id) sp
                 WHERE s.object_id = t.object_id) AS [LastAnalyze],
               NULL                                       AS [LastAutoAnalyze],
               NULL                                       AS [LastVacuum],
               CAST(CASE WHEN EXISTS (SELECT 1 FROM sys.stats s WHERE s.object_id = t.object_id)
                         THEN 1 ELSE 0 END AS bit)        AS [HasStatistics]
        FROM sys.tables t
        JOIN sys.dm_db_partition_stats p ON p.object_id = t.object_id
        WHERE t.is_ms_shipped = 0
        GROUP BY t.schema_id, t.name, t.object_id
        ORDER BY t.name
        """;

    public System.Collections.Generic.IReadOnlyList<string> Maintenance_SelectTableStatsForms()
        => new[] { Maintenance_SelectTableStats() };

    public string Maintenance_SelectStatisticsWindow() =>
        """
        SELECT CAST(sqlserver_start_time AS datetimeoffset) AS [CountersSince],
               CAST(NULL AS bit)                            AS [IsReplica]
        FROM sys.dm_os_sys_info
        """;


    // ============================================================
    // === VALIDATION SQL ===
    // ============================================================

    public string Validation_SelectAllTypes() =>
        "SELECT _id, _name, _db_type, _type FROM _types";
    
    public string Validation_SelectSchemeByName() =>
        "SELECT _id, _id_parent, _name, _alias, _name_space, _structure_hash, _type FROM _schemes WHERE _name = @p0";
    
    public string Validation_SelectStructuresBySchemeId() =>
        """
        SELECT s._id, s._id_parent, s._id_scheme, s._id_override, s._id_type, s._id_list, 
               s._name, s._alias, s._order, s._readonly, s._allow_not_null, 
               s._collection_type, s._key_type, s._is_compress, s._store_null, 
               s._unique, s._unique_version, 
               s._default_value, s._default_editor
        FROM _structures s WHERE s._id_scheme = @p0
        """;
    
    // ============================================================
    // === LAZY LOADER SQL ===
    // ============================================================
    
    public string LazyLoader_SelectObjectBase() =>
        """
        SELECT _id, _id_scheme, _hash, _name, _id_parent, _id_owner, _id_who_change,
               _date_create, _date_modify, _date_begin, _date_complete,
               _key, _value_long, _value_string, _value_guid, _value_bool,
               _value_double, _value_numeric, _value_datetime, _value_bytes, _note
        FROM _objects WHERE _id = @p0
        """;
    
    public string LazyLoader_GetObjectJson() =>
        "SELECT dbo.get_object_json(@p0, @p1)";
    
    /// <summary>
    /// Batch load Props JSON for multiple objects. Uses function call directly in SELECT.
    /// Deep nested objects will be loaded on demand via individual get_object_json calls.
    /// </summary>
    public string LazyLoader_GetObjectJsonBatch() =>
        """
        SELECT CAST(value AS BIGINT) as Id, dbo.get_object_json(CAST(value AS BIGINT), @p1) as JsonData 
        FROM STRING_SPLIT(@p0, ',')
        """;
    
    public string LazyLoader_SelectObjectHash() =>
        "SELECT _hash FROM _objects WHERE _id = @p0";

    public string Transaction_SavepointBegin() => "SAVE TRANSACTION redb_batch_save";
    public string? Transaction_SavepointRelease() => null; // MSSQL savepoints dissolve on their own
    public string Transaction_SavepointRollback() => "ROLLBACK TRANSACTION redb_batch_save";
    
    // ============================================================
    // === QUERY PROVIDER SQL ===
    // ============================================================
    // Legacy SP-based search path is removed. MSSql free path must use the
    // v2-pvt pipeline (see redb.MSSql/sql/v2-pvt/). Throwing here makes any
    // regression on MSSql free immediately visible in tests, mirroring the
    // PostgreSQL pattern in PostgreSqlDialect.cs.
    // MSSql Pro overrides the provider methods and never touches these.
    // ------------------------------------------------------------
    private const string LegacyMsSqlRemovedMsg =
        "Legacy MSSql SQL path is removed. MSSql free provider must use the v2-pvt pipeline.";

    public string Query_SearchObjectsFunction() =>
        throw new NotSupportedException(LegacyMsSqlRemovedMsg + " (search_objects_with_facets)");

    public string Query_SearchObjectsBaseFunction() =>
        throw new NotSupportedException(LegacyMsSqlRemovedMsg + " (search_objects_with_facets_base)");

    public string Query_SearchObjectsProjectionByPathsFunction() =>
        throw new NotSupportedException(LegacyMsSqlRemovedMsg + " (search_objects_with_projection_by_paths)");

    public string Query_SearchObjectsProjectionByIdsFunction() =>
        throw new NotSupportedException(LegacyMsSqlRemovedMsg + " (search_objects_with_projection_by_ids)");

    public string Query_SearchTreeObjectsFunction() =>
        throw new NotSupportedException(LegacyMsSqlRemovedMsg + " (search_tree_objects_with_facets)");

    public string Query_SearchTreeObjectsBaseFunction() =>
        throw new NotSupportedException(LegacyMsSqlRemovedMsg + " (search_tree_objects_with_facets_base)");
    
    /// <summary>
    /// MSSQL uses EXEC and OPENJSON for JSON parameters.
    /// </summary>
    public string Query_CountTemplate() =>
        "SELECT JSON_VALUE({0}(@p0, @p1, NULL, NULL, NULL, @p2), '$.total_count')";
    
    /// <summary>
    /// MSSQL uses EXEC for stored procedures. Procedure returns 'result' column.
    /// </summary>
    public string Query_SearchTemplate() =>
        "EXEC {0} @p0, @p1, @p2, @p3, @p4, @p5";
    
    public string Query_SearchWithDistinctTemplate() =>
        "EXEC {0} @p0, @p1, @p2, @p3, @p4, @p5, @p6";
    
    /// <summary>
    /// MSSQL always uses the _base version; the C# side passes 8 params (the include_facets slot stays).
    /// The _base procedure has dummy @include_facets param that is ignored.
    /// </summary>
    public string Query_SearchFullTemplate() =>
        "EXEC {0} @p0, @p1, @p2, @p3, @p4, @p5, @p6, @p7";
    
    /// <summary>
    /// MSSQL doesn't need explicit JSON cast - it's handled by function signature.
    /// </summary>
    public string Query_JsonCast() => "";
    
    /// <summary>
    /// MSSQL uses STRING_SPLIT instead of array cast.
    /// </summary>
    public string Query_TextArrayCast() => "";
    
    public string Query_BigintArrayCast() => "";
    
    public string Query_ProjectionByPathsTemplate() =>
        throw new NotSupportedException(LegacyMsSqlRemovedMsg + " (projection_by_paths template)");

    public string Query_ProjectionByIdsTemplate(string structureIdsArray) =>
        throw new NotSupportedException(LegacyMsSqlRemovedMsg + " (projection_by_ids template)");
    
    public string Query_CheckPermissionSql() =>
        "SELECT CASE WHEN EXISTS(SELECT 1 FROM dbo.get_user_permissions_for_object(@p0, @p1) WHERE can_select = 1) THEN 1 ELSE 0 END as has_permission";
    
    public string Query_AggregateBatchPreviewSql() =>
        throw new NotSupportedException(LegacyMsSqlRemovedMsg + " (aggregate_batch_preview)");

    public string Query_AggregateFieldSql() =>
        throw new NotSupportedException(LegacyMsSqlRemovedMsg + " (aggregate_field)");

    public string Query_SqlPreviewTemplate() =>
        "EXEC {0} @p0, @p1, @p2, @p3, @p4, @p5, @p6";

    public string Query_AggregateBatchSql() =>
        throw new NotSupportedException(LegacyMsSqlRemovedMsg + " (aggregate_batch)");

    /// <summary>
    /// Simple search for Delete operations - LEGACY. MSSql free must migrate to PVT pipeline.
    /// </summary>
    public string Query_SearchObjectsSimpleSql() =>
        throw new NotSupportedException(LegacyMsSqlRemovedMsg + " (search_objects_simple)");

    public string Query_AggregateGroupedSql() =>
        throw new NotSupportedException(LegacyMsSqlRemovedMsg + " (aggregate_grouped)");

    public string Query_WindowSql() =>
        throw new NotSupportedException(LegacyMsSqlRemovedMsg + " (query_with_window)");
    
    /// <summary>
    /// For Tree procedures, we use temp table to capture EXEC result and extract total_count.
    /// </summary>
    public string Query_TreeCountNormalSql(string functionName) =>
        $@"CREATE TABLE #tmp_cnt (result NVARCHAR(MAX));
        INSERT INTO #tmp_cnt EXEC {functionName} @p0, @p1, 1, 0, NULL, @p2;
        SELECT CAST(JSON_VALUE(result, '$.total_count') AS INT) AS [Value] FROM #tmp_cnt;
        DROP TABLE #tmp_cnt";
    
    public string Query_TreeSearchNormalSql(string functionName) =>
        $"EXEC {functionName} @p0, @p1, @p2, @p3, @p4, @p5";
    
    /// <summary>
    /// Tree search with parent_ids array (8 params).
    /// </summary>
    public string Query_TreeSearchWithParentIdsSql(string functionName) =>
        $"EXEC {functionName} @p0, @p1, @p2, @p3, @p4, @p5, @p6, @p7";
    
    /// <summary>
    /// HasAncestor with tree function (8 params) - MSSQL captures EXEC result in temp table.
    /// </summary>
    public string Query_HasAncestorTreeSql(string functionName) =>
        $@"CREATE TABLE #tmp_result (result NVARCHAR(MAX));
        INSERT INTO #tmp_result EXEC {functionName} @p0, @p1, @p2, NULL, 0, NULL, @p3, 10;
        SELECT CAST(j.id AS NVARCHAR(20)) AS [Value] FROM #tmp_result CROSS APPLY OPENJSON(JSON_QUERY(result, '$.objects')) WITH (id BIGINT '$.id') j;
        DROP TABLE #tmp_result";
    
    /// <summary>
    /// HasAncestor with normal function (6 params) - MSSQL captures EXEC result in temp table.
    /// </summary>
    public string Query_HasAncestorNormalSql(string functionName) =>
        $@"CREATE TABLE #tmp_result (result NVARCHAR(MAX));
        INSERT INTO #tmp_result EXEC {functionName} @p0, @p1, NULL, 0, NULL, 10;
        SELECT CAST(j.id AS NVARCHAR(20)) AS [Value] FROM #tmp_result CROSS APPLY OPENJSON(JSON_QUERY(result, '$.objects')) WITH (id BIGINT '$.id') j;
        DROP TABLE #tmp_result";
    
    /// <summary>
    /// HasDescendant with normal function (6 params) - MSSQL captures EXEC result in temp table.
    /// </summary>
    public string Query_HasDescendantSql(string functionName) =>
        $@"CREATE TABLE #tmp_result (result NVARCHAR(MAX));
        INSERT INTO #tmp_result EXEC {functionName} @p0, @p1, NULL, 0, NULL, 10;
        SELECT CAST(j.id AS NVARCHAR(20)) AS [Value] FROM #tmp_result CROSS APPLY OPENJSON(JSON_QUERY(result, '$.objects')) WITH (id BIGINT '$.id') j;
        DROP TABLE #tmp_result";
    
    /// <summary>
    /// MSSQL: WITH (without RECURSIVE) for traversing ancestors.
    /// </summary>
    public string Query_GetParentIdsFromDescendantsSql(string idsString, int depthLimit) =>
        $@"WITH ancestors AS (
            SELECT _id, _id_parent, 0 as level
            FROM _objects
            WHERE _id IN ({idsString})
            UNION ALL
            SELECT o._id, o._id_parent, a.level + 1
            FROM _objects o
            INNER JOIN ancestors a ON a._id_parent = o._id
            WHERE a.level < {depthLimit}
        )
        SELECT DISTINCT _id FROM ancestors WHERE _id_parent IS NULL OR level > 0";
    
    /// <summary>
    /// MSSQL: capture EXEC result and extract total_count.
    /// </summary>
    public string Query_TreeCountWithParentIdsSql(string functionName) =>
        $@"CREATE TABLE #tmp_cnt (result NVARCHAR(MAX));
        INSERT INTO #tmp_cnt EXEC {functionName} @p0, @p1, @p2, 1, 0, NULL, @p3, @p4;
        SELECT CAST(JSON_VALUE(result, '$.total_count') AS INT) AS [Value] FROM #tmp_cnt;
        DROP TABLE #tmp_cnt";
    
    /// <summary>
    /// MSSQL: Load objects by IDs as JSON using get_object_json function.
    /// </summary>
    public string Query_LoadObjectsByIdsSql(string idsString, int maxDepth) =>
        $@"SELECT dbo.get_object_json(_id, {maxDepth}) AS [Value]
           FROM _objects 
           WHERE _id IN ({idsString})
           ORDER BY _id";
    
    public string Query_TreeSqlPreviewTemplate(string functionName) =>
        $"EXEC {functionName} @p0, @p1, @p2, @p3, @p4, @p5, @p6, @p7";
    
    // ============================================================
    // === SQL PREVIEW FUNCTION NAMES ===
    // ============================================================
    
    // MSSQL: Eager loading not implemented, always use _base (lazy) versions
    public string Query_SqlPreviewFunction() => "dbo.get_search_sql_preview_base";
    
    public string Query_TreeSqlPreviewFunction() => "dbo.get_search_tree_sql_preview_base";
    
    public string Query_TreeSqlPreviewBaseFunction() => "dbo.get_search_tree_sql_preview_base";
    
    // ============================================================
    // === v2-pvt MODULE ENTRY-POINTS (NOT SUPPORTED, phase 1) ===
    // MSSql free still runs the legacy search SQL functions. When the
    // v2-pvt SQL module gets a T-SQL port these methods will start
    // returning real SQL; until then they return null so the dispatcher
    // in QueryProviderBase routes to the legacy search path.
    // ============================================================
    
    public string? Query_BuildPvtSqlFunction() => "dbo.pvt_build_query_sql";

    public string? Query_BuildPvtSqlInvocation(
        long schemeId,
        int? limit,
        int offset,
        int maxDepth,
        bool distinct,
        string sourceMode,
        long[]? treeIds,
        bool hasDistinctOn = false)
    {
        var inv = System.Globalization.CultureInfo.InvariantCulture;
        var limitArg    = limit.HasValue ? limit.Value.ToString(inv) : "NULL";
        var offsetArg   = offset.ToString(inv);
        var maxDepthArg = maxDepth.ToString(inv);
        var distinctArg = distinct ? "1" : "0";
        var modeArg     = sourceMode == "tree" ? "N'tree'" : "N'flat'";
        // Slice does not support tree mode; treeIds always NULL.
        const string treeArg = "NULL";
        var distinctOnArg = hasDistinctOn ? "$3" : "NULL";
        // pvt_build_query_sql(scheme_id, filter, limit, offset, order, max_depth,
        //                     distinct, source_mode, tree_ids, include_seed, polymorphic, distinct_on)
        return "SELECT dbo.pvt_build_query_sql("
             + schemeId.ToString(inv)
             + ", $1, " + limitArg
             + ", " + offsetArg
             + ", $2, " + maxDepthArg
             + ", " + distinctArg
             + ", " + modeArg
             + ", " + treeArg
             + ", 0"   // include_seed
             + ", 1"   // polymorphic
             + ", " + distinctOnArg
             + ") AS [Value]";
    }

    // The inner query numbers its rows in its own order ([_ord], module 0.2.45), restored after the join: a hash or merge
    // join keeps no order, and a number given outside, ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), may run before the sort.
    public string? Query_WrapPvtWithObjectRows(string innerSql) =>
        $"""
        SELECT o._id as Id, o._id_scheme as IdScheme, o._id_parent as IdParent, o._id_owner as IdOwner,
               o._id_who_change as IdWhoChange, o._name as Name, o._hash as Hash,
               o._date_create as DateCreate, o._date_modify as DateModify, o._date_begin as DateBegin,
               o._date_complete as DateComplete, o._key as [Key], o._note as Note,
               o._value_long as ValueLong, o._value_string as ValueString, o._value_guid as ValueGuid,
               o._value_bool as ValueBool, o._value_double as ValueDouble, o._value_numeric as ValueNumeric,
               o._value_datetime as ValueDatetime, o._value_bytes as ValueBytes, o._value_unique as ValueUnique
        FROM ({innerSql}) sub
        JOIN dbo._objects o ON o._id = sub._id
        ORDER BY sub._ord
        """;

    public string? Query_WrapPvtWithObjectJson(string innerSql, int maxDepth) =>
        $"SELECT dbo.get_object_json(t.[_id], {maxDepth.ToString(System.Globalization.CultureInfo.InvariantCulture)}) AS [Value] FROM ({innerSql}) t";

    public string? Query_WrapPvtWithCount(string innerSql) =>
        $"SELECT CAST(COUNT(*) AS BIGINT) AS [Value] FROM ({innerSql}) t";

    public string? Query_WrapPvtWithExists(string innerSql) =>
        $"SELECT CASE WHEN EXISTS ({innerSql}) THEN 1 ELSE 0 END AS [Value]";

    public string? Query_PvtModuleVersionFunction() => "dbo.pvt_module_version";

    // Bump together with the literal RETURNed by dbo.pvt_module_version() in redb.MSSql/sql/v2-pvt/99_module_version.sql.
    public string? Query_PvtRequiredVersion() => "0.2.40.2";

    // Created next to dbo.pvt_module_version() in 99_module_version.sql.
    public string? Query_PvtModuleCompatFunction() => "dbo.pvt_module_compat";

    // Native PVT projection orchestrator — not supported on MSSql (yet).
    // Callers gate on Query_BuildPvtProjectionSqlFunction()==null, so these
    // throws should never fire in practice; they exist to surface a
    // misconfigured caller path immediately.
    public string? Query_BuildPvtProjectionSqlFunction() => null;

    public string? Query_BuildPvtProjectionSqlInvocation(
        long schemeId,
        int? limit,
        int offset,
        int maxDepth,
        bool distinct,
        string sourceMode,
        long[]? treeIds,
        bool hasDistinctOn = false)
        => throw new NotSupportedException("Native PVT projection (pvt_build_projection_sql) is not supported on MSSql yet.");

    public string? Query_WrapPvtProjectionRowsAsJson(string innerSql, bool includeId)
        => throw new NotSupportedException("Native PVT projection (pvt_build_projection_sql) is not supported on MSSql yet.");
    
    // ============================================================
    // === SOFT DELETE ===
    // ============================================================
    
    /// <summary>
    /// Calls sp_mark_for_deletion procedure to soft-delete objects.
    /// Params: @p0=objectIds (comma-separated string), @p1=userId, @p2=trashParentId (nullable)
    /// Returns via OUTPUT params: @trash_id, @marked_count
    /// </summary>
    public string SoftDelete_MarkForDeletion() => 
        "DECLARE @trash_id BIGINT, @marked_count BIGINT; EXEC sp_mark_for_deletion @p0, @p1, @p2, @trash_id OUTPUT, @marked_count OUTPUT; SELECT @trash_id AS trash_id, @marked_count AS marked_count;";
    
    /// <summary>
    /// Calls sp_purge_trash procedure to physically delete objects from trash.
    /// Params: @p0=trashId, @p1=batchSize
    /// Returns via OUTPUT params: @deleted_count, @remaining_count
    /// </summary>
    public string SoftDelete_PurgeTrash() => 
        "DECLARE @deleted_count BIGINT, @remaining_count BIGINT; EXEC sp_purge_trash @p0, @p1, @deleted_count OUTPUT, @remaining_count OUTPUT; SELECT @deleted_count AS deleted_count, @remaining_count AS remaining_count;";

    /// <summary>
    /// Objects of a trash container referenced by live objects, with the referencing objects.
    /// Params: @p0=trashId. Returns: referenced_id, referencing_id (at most 100 pairs).
    /// </summary>
    public string SoftDelete_SelectLiveReferrersOfTrash() => """
        SELECT DISTINCT TOP (100) o.[_id] AS referenced_id, r.[_id] AS referencing_id
        FROM [dbo].[_objects] o
        INNER JOIN [dbo].[_values] v ON v.[_Object] = o.[_id]
        INNER JOIN [dbo].[_objects] r ON r.[_id] = v.[_id_object]
        WHERE o.[_id_parent] = @p0
          AND r.[_id_scheme] <> -10
        ORDER BY referenced_id, referencing_id
        """;
    
    /// <summary>
    /// Gets deletion progress for a specific trash container.
    /// Params: @p0=trashId
    /// Returns: trash_id, total, deleted, status, started_at, owner_id
    /// </summary>
    public string SoftDelete_GetDeletionProgress() => """
        SELECT 
            [_id] AS trash_id,
            COALESCE([_value_long], 0) AS total,
            COALESCE([_key], 0) AS deleted,
            COALESCE([_value_string], 'pending') AS status,
            [_date_create] AS started_at,
            [_id_owner] AS owner_id
        FROM [dbo].[_objects] 
        WHERE [_id] = @p0 AND [_id_scheme] = -10
        """;
    
    /// <summary>
    /// Gets all active deletions for a user.
    /// Params: @p0=userId
    /// Returns: trash_id, total, deleted, status, started_at, owner_id
    /// </summary>
    public string SoftDelete_GetUserActiveDeletions() => """
        SELECT 
            [_id] AS trash_id,
            COALESCE([_value_long], 0) AS total,
            COALESCE([_key], 0) AS deleted,
            COALESCE([_value_string], 'pending') AS status,
            [_date_create] AS started_at,
            [_id_owner] AS owner_id
        FROM [dbo].[_objects] 
        WHERE [_id_owner] = @p0 
          AND [_id_scheme] = -10 
          AND [_id_parent] IS NULL
          AND [_value_string] IN ('pending', 'running')
        ORDER BY [_date_create] DESC
        """;
    
    /// <summary>
    /// Gets orphaned deletion tasks for recovery at startup.
    /// CLUSTER-SAFE: Only returns pending OR running with stale _date_modify.
    /// Params: @p0=timeoutMinutes
    /// Returns: trash_id, total, deleted, status, owner_id
    /// </summary>
    public string SoftDelete_GetOrphanedTasks() => """
        SELECT 
            [_id] AS trash_id,
            COALESCE([_value_long], 0) AS total,
            COALESCE([_key], 0) AS deleted,
            COALESCE([_value_string], 'pending') AS status,
            [_id_owner] AS owner_id
        FROM [dbo].[_objects] 
        WHERE [_id_scheme] = -10 
          AND [_id_parent] IS NULL
          AND (
            [_value_string] = 'pending'
            OR (
              [_value_string] = 'running' 
              AND [_date_modify] < DATEADD(MINUTE, -@p0, SYSDATETIMEOFFSET())
            )
          )
        ORDER BY [_date_create]
        """;
    
    /// <summary>
    /// Atomically claim an orphaned task for processing.
    /// CLUSTER-SAFE: UPDATE with condition prevents race.
    /// Params: @p0=trashId, @p1=timeoutMinutes
    /// Returns: affected rows (1=success, 0=already taken)
    /// </summary>
    public string SoftDelete_ClaimOrphanedTask() => """
        UPDATE [dbo].[_objects] WITH (ROWLOCK)
        SET [_value_string] = 'running',
            [_date_modify] = SYSDATETIMEOFFSET()
        WHERE [_id] = @p0 
          AND [_id_scheme] = -10
          AND (
            [_value_string] = 'pending'
            OR (
              [_value_string] = 'running' 
              AND [_date_modify] < DATEADD(MINUTE, -@p1, SYSDATETIMEOFFSET())
            )
          )
        """;
    
    // ============================================================
    // === METADATA CACHE WARMUP ===
    // ============================================================
    
    /// <summary>
    /// MSSQL uses stored procedure, returns same columns as PostgreSQL function.
    /// </summary>
    public string Warmup_AllMetadataCaches() =>
        "EXEC warmup_all_metadata_caches";
}

