using Microsoft.Extensions.DependencyInjection;
using redb.Core.Models.Configuration;
using redb.Core.Services;

namespace redb.Core.Extensions;

/// <summary>
/// Infrastructure interface for database providers and Pro extensions.
/// Similar to EF Core's IDbContextOptionsBuilderInfrastructure.
/// Used by UsePostgres(), UseMsSql(), AddRedbPro(), etc.
/// </summary>
public interface IRedbOptionsBuilderInfrastructure
{
    /// <summary>
    /// Service collection for registering services.
    /// </summary>
    IServiceCollection Services { get; }
    
    /// <summary>
    /// Configuration instance to be populated by provider.
    /// </summary>
    RedbServiceConfiguration Configuration { get; }
    
    /// <summary>
    /// Whether Pro version is being configured.
    /// Used by AddRedbPro() to mark Pro mode.
    /// </summary>
    bool IsPro { get; set; }
    
    /// <summary>
    /// Kept for source compatibility. redb Pro needs no key: every Pro feature is on without one, and a value given here
    /// unlocks nothing.
    /// </summary>
    string? LicenseKey { get; set; }
    
    /// <summary>
    /// Register provider-specific services.
    /// Called by UsePostgres(), UseMsSql(), etc.
    /// </summary>
    /// <param name="registration">Action that registers provider services.
    /// Parameters: services, configuration, isPro</param>
    void SetProviderRegistration(Action<IServiceCollection, RedbServiceConfiguration, bool> registration);
    
    /// <summary>
    /// Finalize configuration and register all services.
    /// Called after UseXxx() and Configure() methods.
    /// </summary>
    void Build();
}

/// <summary>
/// Builder for configuring REDB services.
/// Database providers (UsePostgres, UseMsSql) register their implementations via IRedbOptionsBuilderInfrastructure.
/// </summary>
public class RedbOptionsBuilder : IRedbOptionsBuilderInfrastructure
{
    private readonly IServiceCollection _services;
    private readonly RedbServiceConfiguration _configuration = new();
    private Action<IServiceCollection, RedbServiceConfiguration, bool>? _providerRegistration;
    
    private bool _isPro;
    private string? _licenseKey;
    
    public RedbOptionsBuilder(IServiceCollection services)
    {
        _services = services;
    }
    
    /// <summary>
    /// Kept for source compatibility. redb Pro needs no key: every Pro feature is on without one, and a value given here
    /// unlocks nothing.
    /// </summary>
    /// <param name="licenseKey">Kept for source compatibility; unlocks nothing.</param>
    /// <returns>Builder for chaining</returns>
    public RedbOptionsBuilder WithLicense(string licenseKey)
    {
        _licenseKey = licenseKey;
        return this;
    }
    
    /// <summary>
    /// Configure RedbServiceConfiguration options.
    /// </summary>
    /// <example>
    /// builder.Configure(c => {
    ///     c.EnablePropsCache = true;
    ///     c.PropsSaveStrategy = PropsSaveStrategy.ChangeTracking;
    /// });
    /// </example>
    public RedbOptionsBuilder Configure(Action<RedbServiceConfiguration> configure)
    {
        configure(_configuration);
        return this;
    }
    
    // === IRedbOptionsBuilderInfrastructure explicit implementation ===
    // Available to providers/Pro via cast: ((IRedbOptionsBuilderInfrastructure)builder)
    
    IServiceCollection IRedbOptionsBuilderInfrastructure.Services => _services;
    
    RedbServiceConfiguration IRedbOptionsBuilderInfrastructure.Configuration => _configuration;
    
    bool IRedbOptionsBuilderInfrastructure.IsPro
    {
        get => _isPro;
        set => _isPro = value;
    }
    
    string? IRedbOptionsBuilderInfrastructure.LicenseKey
    {
        get => _licenseKey;
        set => _licenseKey = value;
    }
    
    void IRedbOptionsBuilderInfrastructure.SetProviderRegistration(
        Action<IServiceCollection, RedbServiceConfiguration, bool> registration)
    {
        if (_providerRegistration != null)
            throw new InvalidOperationException(
                "Database provider already configured. Call UsePostgres/UseMsSql only once.");
        _providerRegistration = registration;
    }
    
    void IRedbOptionsBuilderInfrastructure.Build()
    {
        if (_providerRegistration == null)
            throw new InvalidOperationException(
                "No database provider configured. Call UsePostgres() or UseMsSql() in the options builder.");
        
        // Register configuration
        _services.AddSingleton(_configuration);

        // Default password hasher: bcrypt, DI-overridable. TryAdd so a user registration made
        // before AddRedb wins. Never SimplePasswordHasher here - a bare deployment must not
        // fall back to salted SHA256 (external security report, 2026-09-08).
        Microsoft.Extensions.DependencyInjection.Extensions.ServiceCollectionDescriptorExtensions
            .TryAddSingleton<Security.IPasswordHasher, Security.BcryptPasswordHasher>(_services);

        // Save interceptors subscribed at run time. TryAdd: a registry put in before AddRedb is kept, so containers
        // that receive the same instance (a host and the named instances it builds) share one set of subscriptions.
        Microsoft.Extensions.DependencyInjection.Extensions.ServiceCollectionDescriptorExtensions
            .TryAddSingleton<Interception.IRedbSaveInterceptorRegistry, Interception.RedbSaveInterceptorRegistry>(_services);

        // Schema init hosted service — must be registered BEFORE provider services
        // so it runs before BackgroundDeletionService that queries _objects table
        _services.AddHostedService<RedbInitHostedService>();
        
        // Register provider-specific services
        _providerRegistration(_services, _configuration, _isPro);
    }
}
