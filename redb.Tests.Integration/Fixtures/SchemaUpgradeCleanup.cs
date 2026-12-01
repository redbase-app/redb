namespace redb.Tests.Integration.Fixtures;

/// <summary>
/// Removes what a schema-upgrade test class created on the test server (its databases, its login or role) when the
/// class is done, whether its tests passed or failed. The class registers the removal; the databases live for the whole
/// class, because every test of it starts from the deployed one.
/// </summary>
public sealed class SchemaUpgradeCleanup : IAsyncLifetime
{
    private Func<Task>? _remove;

    /// <summary>
    /// A suffix of this run for the names of the databases and the login or role of the class: two runs on one server
    /// (a host run and a direct one) must not drop each other's database in the middle of a test.
    /// </summary>
    public string Suffix { get; } = Guid.NewGuid().ToString("N")[..8];

    /// <summary>The removal of the first test instance is kept: every instance of a class names the same objects.</summary>
    public void Register(Func<Task> remove) => _remove ??= remove;

    public Task InitializeAsync() => Task.CompletedTask;

    public Task DisposeAsync() => _remove?.Invoke() ?? Task.CompletedTask;
}
