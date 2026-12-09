using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using redb.Core.Extensions;
using redb.SQLite.Extensions;
using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.Sqlite;

public class SqliteClassInObjectPlaceWarningTests : ClassInObjectPlaceWarningTestsBase<ObjectPlaceWarningFreeProps>
{
    protected override string DbFile => "redb_tests_object_place_free.db";

    protected override string SchemeName => "ObjectPlaceWarningFree";

    protected override ServiceProvider Build(string dbFile, CapturingLoggerProvider capture)
    {
        redb.SQLite.Data.SqliteDataSource.NativeExtensionPath ??= SqliteTestSupport.ResolveNativeExtension();
        var cs = $"Data Source={dbFile}";
        SqliteTestSupport.DeleteDbFiles(cs);
        var services = new ServiceCollection();
        services.AddLogging(b => b.AddProvider(capture).SetMinimumLevel(LogLevel.Warning));
        services.AddRedb(options => options.UseSqlite(cs).Configure(c => c.CacheDomain = $"object-place-{Guid.NewGuid():N}"));
        return services.BuildServiceProvider();
    }
}
