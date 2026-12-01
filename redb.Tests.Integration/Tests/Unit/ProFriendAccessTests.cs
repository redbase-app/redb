using System.Reflection;
using System.Runtime.CompilerServices;

namespace redb.Tests.Integration.Tests.Unit;

/// <summary>
/// redb.Postgres and redb.MSSql give their Pro provider access to the batch methods of their connections, which are
/// internal. The grant names the public key of the Pro assemblies (RedbProPublicKey of the root Directory.Build.props).
/// Built without that property, the grant came out as "PublicKey=" and granted nothing: the build stayed green and a
/// list query of Pro threw MethodAccessException at run time. Each grant must carry the key the Pro provider is signed
/// with.
/// </summary>
public class ProFriendAccessTests
{
    [Theory]
    [InlineData(typeof(redb.Postgres.RedbService), typeof(redb.Postgres.Pro.Query.PvtSqlGenerator))]
    [InlineData(typeof(redb.MSSql.RedbService), typeof(redb.MSSql.Pro.Query.PvtSqlGenerator))]
    public void FreeProvider_GrantsItsProProvider_ByTheProPublicKey(Type freeType, Type proType)
    {
        var pro = proType.Assembly.GetName();
        var proKey = Convert.ToHexString(pro.GetPublicKey() ?? []);
        proKey.Should().NotBeEmpty($"{pro.Name} is strong-named");

        var grants = freeType.Assembly.GetCustomAttributes<InternalsVisibleToAttribute>()
            .Select(a => a.AssemblyName)
            .Where(n => n.StartsWith(pro.Name + ",", StringComparison.Ordinal) || n == pro.Name)
            .ToList();

        grants.Should().ContainSingle($"{freeType.Assembly.GetName().Name} grants {pro.Name} friend access");
        var key = grants[0].Split("PublicKey=", 2) is [_, var k] ? k.Trim() : "";
        key.Should().NotBeEmpty("a grant without a key reaches no signed assembly");
        key.Should().BeEquivalentTo(proKey, "the grant names the key the Pro provider is signed with");
    }
}
