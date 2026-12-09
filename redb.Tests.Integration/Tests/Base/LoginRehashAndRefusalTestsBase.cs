using redb.Core;
using redb.Core.Models.Contracts;
using redb.Core.Models.Users;
using redb.Core.Security;

namespace redb.Tests.Integration.Tests.Base;

/// <summary>
/// ValidateUserAsync after the login hardening of 4.8.1: a legacy SHA256+salt hash is rewritten as bcrypt by the first
/// successful login, and every refusal branch (missing login, disabled user, empty or unknown stored hash, wrong
/// password on either format) still refuses. The response time of the refusals is not asserted here.
/// </summary>
public abstract class LoginRehashAndRefusalTestsBase
{
    protected readonly IRedbService Redb;

    protected LoginRehashAndRefusalTestsBase(IRedbService redb) => Redb = redb;

    private static string FreshLogin() => "login_" + Guid.NewGuid().ToString("N")[..12];

    private Task<string?> StoredHashAsync(long id) =>
        Redb.Context.ExecuteScalarAsync<string>($"SELECT _password FROM _users WHERE _id = {id}");

    private Task SetStoredHashAsync(long id, string hash) =>
        Redb.Context.ExecuteAsync($"UPDATE _users SET _password = '{hash}' WHERE _id = {id}");

    /// <summary>Creates a user with the given password, runs the check, deletes the user whatever the outcome.</summary>
    private async Task WithUserAsync(string password, Func<string, IRedbUser, Task> check)
    {
        var login = FreshLogin();
        var user = await Redb.UserProvider.CreateUserAsync(
            new CreateUserRequest { Login = login, Name = login, Password = password });
        try
        {
            await check(login, user);
        }
        finally
        {
            await Redb.Context.ExecuteAsync($"DELETE FROM _users WHERE _id = {user.Id}");
        }
    }

    [Fact]
    public Task LegacyHash_SuccessfulLogin_IsRewrittenAsBcrypt() => WithUserAsync("placeholder", async (login, user) =>
    {
        var legacy = new SimplePasswordHasher().HashPassword("old-password");
        await SetStoredHashAsync(user.Id, legacy);

        var validated = await Redb.UserProvider.ValidateUserAsync(login, "old-password");

        validated.Should().NotBeNull();
        var stored = await StoredHashAsync(user.Id);
        stored.Should().StartWith("$2", "the first successful login rewrites a legacy hash as bcrypt");
        validated!.Password.Should().Be(stored, "the returned user carries the hash now stored");
        (await Redb.UserProvider.ValidateUserAsync(login, "old-password")).Should().NotBeNull(
            "the same password logs in against the new hash");
        (await StoredHashAsync(user.Id)).Should().Be(stored, "a bcrypt hash is not rewritten again");
    });

    [Fact]
    public Task LegacyHash_WrongPassword_RefusesAndKeepsTheHash() => WithUserAsync("placeholder", async (login, user) =>
    {
        var legacy = new SimplePasswordHasher().HashPassword("old-password");
        await SetStoredHashAsync(user.Id, legacy);

        (await Redb.UserProvider.ValidateUserAsync(login, "wrong-password")).Should().BeNull();
        (await StoredHashAsync(user.Id)).Should().Be(legacy, "only a successful login rewrites the hash");
    });

    [Fact]
    public Task BcryptHash_WrongPassword_Refuses() => WithUserAsync("correct-horse", async (login, _) =>
    {
        (await Redb.UserProvider.ValidateUserAsync(login, "wrong-password")).Should().BeNull();
        (await Redb.UserProvider.ValidateUserAsync(login, "correct-horse")).Should().NotBeNull();
    });

    [Fact]
    public async Task MissingLogin_Refuses()
    {
        (await Redb.UserProvider.ValidateUserAsync(FreshLogin(), "any-password")).Should().BeNull();
    }

    [Fact]
    public Task DisabledUser_RefusesEvenWithTheRightPassword() => WithUserAsync("correct-horse", async (login, user) =>
    {
        (await Redb.UserProvider.DisableUserAsync(user)).Should().BeTrue();

        (await Redb.UserProvider.ValidateUserAsync(login, "correct-horse")).Should().BeNull();
    });

    [Fact]
    public Task EmptyStoredHash_Refuses() => WithUserAsync("correct-horse", async (login, user) =>
    {
        await SetStoredHashAsync(user.Id, "");

        (await Redb.UserProvider.ValidateUserAsync(login, "correct-horse")).Should().BeNull();
        (await StoredHashAsync(user.Id)).Should().BeEmpty("a refused login writes nothing");
    });

    [Fact]
    public Task UnknownStoredHashFormat_Refuses() => WithUserAsync("correct-horse", async (login, user) =>
    {
        await SetStoredHashAsync(user.Id, "not-a-known-hash-format");

        (await Redb.UserProvider.ValidateUserAsync(login, "not-a-known-hash-format")).Should().BeNull();
        (await StoredHashAsync(user.Id)).Should().Be("not-a-known-hash-format", "a refused login writes nothing");
    });
}
