using System.Text.RegularExpressions;
using Microsoft.Extensions.DependencyInjection;
using redb.Core;
using redb.Core.Extensions;
using redb.Export.Providers;
using redb.SQLite.Extensions;

namespace redb.Export.Services;

/// <summary>
/// Creates the redb schema in a database, as <c>redb init</c> does: the schema an export can be imported into.
/// </summary>
public static class SchemaInitService
{
    /// <summary>
    /// Creates the schema. PostgreSQL and SQL Server run the provider's initialization script, which deploys the module
    /// too, into a database without the redb schema only: one that holds it is refused before anything runs. SQLite goes through the SQLite service's <see cref="IRedbService.EnsureDatabaseAsync"/>: the schema script
    /// and then the file stamp (<c>PRAGMA user_version</c> and the <c>_schema_compat</c> row) that the service and the
    /// export schema check read. The script alone left the file unstamped, and an import into it was refused as into
    /// an older file.
    /// </summary>
    /// <param name="provider">postgres, mssql or sqlite (the names <c>redb init</c> takes).</param>
    /// <param name="connectionString">The database.</param>
    /// <param name="log">Progress lines, or null.</param>
    /// <param name="ct">Cancellation token.</param>
    public static async Task InitializeAsync(string provider, string connectionString, Action<string>? log = null,
        CancellationToken ct = default)
    {
        if (IsSqlite(provider))
        {
            var services = new ServiceCollection();
            services.AddRedb(options => options.UseSqlite(connectionString));
            await using var serviceProvider = services.BuildServiceProvider();
            log?.Invoke("Creating the schema through the SQLite service...");
            await serviceProvider.GetRequiredService<IRedbService>().EnsureDatabaseAsync();
            return;
        }

        await using var dataProvider = ProviderFactory.Create(provider);
        await dataProvider.OpenAsync(connectionString, ct);

        // The scripts create a schema in an empty database. Run over an existing one, the SQL Server script drops every
        // foreign key and the id sequence in batches of their own before its first CREATE TABLE fails, and the
        // database is left without them: refused before anything runs.
        if (await RedbSchemaProbe.ExistsAsync(dataProvider, ct))
        {
            throw new InvalidOperationException(
                "The database already holds the redb schema; `redb init` creates it in an empty database only and has " +
                $"changed nothing. Upgrade an existing schema with `redb schema --upgrade --provider {dataProvider.Name}` " +
                "or by starting the service; to start over, drop and create the database first.");
        }

        var sql = GetSchemaScript(provider);
        log?.Invoke($"Schema script: {sql.Length:N0} characters.");

        if (IsMssql(provider))
        {
            var executed = 0;
            foreach (var batch in Regex.Split(sql, @"^\s*GO\s*$", RegexOptions.Multiline | RegexOptions.IgnoreCase))
            {
                var trimmed = batch.Trim();
                if (string.IsNullOrEmpty(trimmed)) continue;

                await using var command = dataProvider.Connection.CreateCommand();
                command.CommandText = trimmed;
                command.CommandTimeout = 300;
                await command.ExecuteNonQueryAsync(ct);
                executed++;
            }
            log?.Invoke($"Executed {executed} SQL batches.");
        }
        else
        {
            await using var command = dataProvider.Connection.CreateCommand();
            command.CommandText = sql;
            command.CommandTimeout = 300;
            await command.ExecuteNonQueryAsync(ct);
        }
    }

    /// <summary>The full schema initialization script of a provider, embedded in its assembly.</summary>
    /// <param name="provider">postgres, mssql or sqlite.</param>
    public static string GetSchemaScript(string provider)
    {
        var (assembly, resourceName) = provider.ToLowerInvariant() switch
        {
            "postgres" or "postgresql" or "pgsql" =>
                (typeof(redb.Postgres.RedbService).Assembly, "redb.Postgres.sql.redb_init.sql"),
            "mssql" or "sqlserver" =>
                (typeof(redb.MSSql.RedbService).Assembly, "redb.MSSql.sql.redb_init.sql"),
            "sqlite" =>
                (typeof(redb.SQLite.RedbService).Assembly, "redb.SQLite.sql.redbSqlite.sql"),
            _ => throw new ArgumentException($"Unknown provider: {provider}", nameof(provider))
        };

        using var stream = assembly.GetManifestResourceStream(resourceName)
            ?? throw new InvalidOperationException(
                $"Embedded resource '{resourceName}' not found in {assembly.GetName().Name}.");
        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }

    private static bool IsMssql(string provider) => provider.ToLowerInvariant() is "mssql" or "sqlserver";

    private static bool IsSqlite(string provider) => provider.ToLowerInvariant() is "sqlite";
}
