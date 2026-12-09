namespace redb.Core;

/// <summary>The messages of the public members marked <see cref="System.ObsoleteAttribute"/>.</summary>
internal static class RedbDeprecation
{
    /// <summary>Object permissions and roles: kept as they are in the 4.x line, no further development.</summary>
    public const string PermissionsAndRoles =
        "Object permissions and roles are deprecated and will be removed in a future major version. Authorise in the " +
        "application (as redb.Identity does) or use the database's own roles and row-level security.";

    /// <summary>
    /// Per-user configuration: the service never applied it to saving, loading or caches; the types stay until the next
    /// major version.
    /// </summary>
    public const string UserConfiguration =
        "Per-user configuration is not applied by the service and will be removed in the next major version.";
}
