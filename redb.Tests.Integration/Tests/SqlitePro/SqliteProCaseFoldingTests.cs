using redb.Tests.Integration.Fixtures;
using redb.Tests.Integration.Tests.Base;

namespace redb.Tests.Integration.Tests.SqlitePro;

/// <summary>
/// SQLite Pro, StringCollation set: the same expectations as the free SqliteCaseFoldingTests. Pro builds its SQL in C#
/// but runs it on connections of the data source its registration creates.
/// </summary>
[Collection("SqliteProCollation")]
public class SqliteProCaseFoldingTests : CaseFoldingTestsBase
{
    public SqliteProCaseFoldingTests(SqliteProCollationFixture fixture) : base(fixture.Redb) { }

    // .NET ToLowerInvariant folds character by character, like ICU root.
    protected override bool FoldsSharpSToDoubleS => false;
    protected override bool FoldsTurkishDottedI  => false;

    protected override bool PlainStartsWithIsCaseSensitive => false;
}
