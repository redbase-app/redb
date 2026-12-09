using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.MsSql;

[Collection("MsSql")]
public class MsSqlDictionaryTests : DictionaryTestsBase
{
    public MsSqlDictionaryTests(MsSqlFixture fixture) : base(fixture.Redb) { }

    protected override int? DictionaryKeyBound => 430;
}
