using Microsoft.Extensions.DependencyInjection;
using redb.Core.Models.Configuration;
using redb.Core.Pro.Extensions;
using redb.SQLite.Pro.Extensions;
using redb.Tests.Integration.Tests.Sqlite;

namespace redb.Tests.Integration.Tests.SqlitePro;

/// <summary>
/// The index check and its repair on a SQLite file with Pro: the base indexes and the module indexes in use, see
/// <see cref="Base.IndexRepairTestsBase"/>.
/// </summary>
public class SqliteProIndexRepairTests : SqliteIndexRepairTests
{
    protected override void AddRedb(IServiceCollection services, string connectionString, Action<RedbServiceConfiguration> configure)
        => services.AddRedbPro(o => o.UseSqlite(connectionString).Configure(configure));
}
