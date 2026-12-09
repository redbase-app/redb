using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using redb.Core.Pro.Extensions;
using redb.SQLite.Pro.Extensions;
using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.SqlitePro;

public class SqliteProClassInObjectPlaceWarningTests : ClassInObjectPlaceWarningTestsBase<ObjectPlaceWarningProProps>
{
    protected override string DbFile => "redb_tests_object_place_pro.db";

    protected override string SchemeName => "ObjectPlaceWarningPro";

    protected override ServiceProvider Build(string dbFile, CapturingLoggerProvider capture)
    {
        redb.SQLite.Data.SqliteDataSource.NativeExtensionPath ??= SqliteTestSupport.ResolveNativeExtension();
        var cs = $"Data Source={dbFile}";
        SqliteTestSupport.DeleteDbFiles(cs);
        var services = new ServiceCollection();
        services.AddLogging(b => b.AddProvider(capture).SetMinimumLevel(LogLevel.Warning));
        services.AddRedbPro(options => options.UseSqlite(cs).Configure(c => c.CacheDomain = $"object-place-{Guid.NewGuid():N}"));
        return services.BuildServiceProvider();
    }
}
