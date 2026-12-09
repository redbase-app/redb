using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using redb.Core.Pro.Extensions;
using redb.Postgres.Pro.Extensions;
using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.PostgresPro;

[Collection("PostgresPro")]
public class PostgresProKeyCacheRepeatTests : KeyCacheRepeatTestsBase
{
    public PostgresProKeyCacheRepeatTests(PostgresProFixture fixture) { _ = fixture; }

    protected override ServiceProvider Build(string applicationName)
    {
        var config = new ConfigurationBuilder().AddJsonFile("appsettings.json").Build();
        var cs = config.GetConnectionString("Postgres")! + $";Application Name={applicationName}";
        var services = new ServiceCollection();
        services.AddLogging(b => b.SetMinimumLevel(LogLevel.Warning));
        services.AddRedbPro(options =>
        {
            options.UsePostgres(cs).Configure(c => c.EnablePvtPrefilter = ProTestOptions.PvtPrefilter);
            if (config["Redb:License"] is { Length: > 0 } license)
                options.WithLicense(license);
        });
        return services.BuildServiceProvider();
    }

    protected override string SequenceTopSql => "SELECT last_value FROM global_identity";

    protected override string SequenceRestartSql(long next) => $"SELECT setval('global_identity', {next - 1})";
}
