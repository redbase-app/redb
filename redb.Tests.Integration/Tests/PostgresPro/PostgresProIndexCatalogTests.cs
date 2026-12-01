using Microsoft.Extensions.DependencyInjection;
using redb.Core.Models;
using redb.Core.Models.Configuration;
using redb.Postgres.Pro.Sql;
using redb.Postgres.Sql;
using redb.Tests.Integration.Tests.Postgres;

namespace redb.Tests.Integration.Tests.PostgresPro;

/// <summary>
/// PostgresProIndexCatalog.Pro, the indexes of the streams query form, against a fresh PostgreSQL Pro database of this
/// build with the planner on (see <see cref="Base.IndexCatalogTestsBase"/>).
/// </summary>
public class PostgresProIndexCatalogTests : PostgresIndexCatalogTests
{
    protected override void AddRedb(IServiceCollection services, string connectionString, Action<RedbServiceConfiguration> configure)
        => redb.Core.Pro.Extensions.RedbProServiceCollectionExtensions.AddRedbPro(services,
            o => redb.Postgres.Pro.Extensions.PostgresProOptionsExtensions.UsePostgres(o, connectionString).Configure(configure));

    protected override IReadOnlyList<RedbExpectedIndex> Catalog => PostgresProIndexCatalog.Pro;

    protected override IReadOnlyList<RedbExpectedIndex> CoveredElsewhere => PostgresIndexCatalog.Base;

    protected override (string File, string Namespace, string Class, string Member, RedbIndexOrigin Origin) Target =>
        ("redb.Postgres.Pro/Sql/PostgresProIndexCatalog.g.cs", "redb.Postgres.Pro.Sql", "PostgresProIndexCatalog", "Pro", RedbIndexOrigin.ProModule);
}

/// <summary>The streams indexes of PostgreSQL Pro are built once (see <see cref="Base.StreamsIndexOnceTestsBase"/>).</summary>
public class PostgresProStreamsIndexOnceTests : Base.StreamsIndexOnceTestsBase
{
    protected override async Task<string> CreateDatabaseAsync(string name)
    {
        await PostgresIndexCatalogTests.ExecAdminAsync($"CREATE DATABASE \"{name}\"");
        return new Npgsql.NpgsqlConnectionStringBuilder(PostgresIndexCatalogTests.AdminBase) { Database = name }.ConnectionString;
    }

    protected override async Task DropDatabaseAsync(string name)
    {
        Npgsql.NpgsqlConnection.ClearAllPools();
        await PostgresIndexCatalogTests.ExecAdminAsync($"DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)");
    }

    protected override void AddRedbPro(IServiceCollection services, string connectionString, Action<RedbServiceConfiguration> configure)
        => redb.Core.Pro.Extensions.RedbProServiceCollectionExtensions.AddRedbPro(services,
            o => redb.Postgres.Pro.Extensions.PostgresProOptionsExtensions.UsePostgres(o, connectionString).Configure(configure));

    protected override string StreamsIndex => "IX__objects__scheme_id";

    protected override string DropStreamsIndexSql => "DROP INDEX \"IX__objects__scheme_id\"";
}
