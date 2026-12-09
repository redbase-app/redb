namespace redb.Tests.Integration.Fixtures;

/// <summary>
/// Removes what a schema-upgrade test class created on the test server (its databases, its login or role) when the
/// class is done, whether its tests passed or failed. The class registers the removal; the databases live for the whole
/// class, because every test of it starts from the deployed one.
/// </summary>
public sealed class SchemaUpgradeCleanup : IAsyncLifetime
{
    private Func<Task>? _remove;

    /// <summary>The removal of the first test instance is kept: every instance of a class names the same objects.</summary>
    public void Register(Func<Task> remove) => _remove ??= remove;

    public Task InitializeAsync() => Task.CompletedTask;

    public Task DisposeAsync() => _remove?.Invoke() ?? Task.CompletedTask;
}
