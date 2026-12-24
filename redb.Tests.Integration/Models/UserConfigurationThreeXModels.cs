using redb.Core.Attributes;

namespace redb.Tests.Integration.Models;

/// <summary>
/// A field the user configuration of a 3.x database still has: the test moves its structure into the scheme of the user
/// configuration, as a database upgraded from 3.x holds it.
/// </summary>
[RedbScheme("User configuration of 3.x", Name = "user_config_three_x")]
public class UserConfigurationThreeXProps
{
    public bool? EnableLazyLoadingForProps { get; set; }
}
