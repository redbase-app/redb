using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.Sqlite;

[Collection("Sqlite")]
public class SqliteEnumDictionaryKeyTests : EnumDictionaryKeyTestsBase
{
    public SqliteEnumDictionaryKeyTests(SqliteFixture fixture) : base(fixture.Redb) { }

    /// <summary>
    /// Free reads the dictionary from the JSON its module builds; the shared converter refuses the key with a JsonException
    /// that names the field's path but not the key. Free is not changed on develop (owner, 2026-11-27): this pins it.
    /// </summary>
    protected override void AssertUnreadableKey(Exception thrown)
        => thrown.ToString().Should().Contain("EntryByShade", "the path of the field is named");
}
