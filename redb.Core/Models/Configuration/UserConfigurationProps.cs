using System;
using redb.Core.Attributes;
using redb.Core.Models.Entities;

namespace redb.Core.Models.Configuration
{
    /// <summary>
    /// User configuration - personal settings and quotas
    /// All fields are nullable - null means "not overridden, take from higher configuration"
    /// Priority chain: RedbServiceConfiguration (sys) -> Default User Config -> Role Config -> User Config
    /// </summary>
    // Version 1: EnableLazyLoadingForProps left the class in 4.0, and a database upgraded from 3.x still holds it. An
    // equal version only keeps such a field and warns at every start; the higher one lets the sync delete it.
    [RedbScheme("User configuration", Version = 1)]
    [System.Obsolete(RedbDeprecation.UserConfiguration)]
    public class UserConfigurationProps
    {
        // === CACHE QUOTAS ===
        
        /// <summary>
        /// Not applied: the props cache has one process-wide limit,
        /// <see cref="RedbServiceConfiguration.PropsCacheMaxSize"/>, and no quota per user. The value is
        /// still stored with the configuration object, and no longer merged into
        /// <see cref="EffectiveUserConfiguration"/>.
        /// </summary>
        [Obsolete("Not applied: the props cache has one process-wide limit, RedbServiceConfiguration.PropsCacheMaxSize. " +
                  "The value is stored but no longer merged into the effective configuration.")]
        public int? PropsCacheSize { get; set; }
        
        /// <summary>
        /// User list cache quota
        /// null = use value from higher configuration
        /// </summary>
        public int? ListCacheSize { get; set; }
        
        /// <summary>
        /// Object cache TTL (in minutes)
        /// null = use value from higher configuration
        /// </summary>
        public int? PropsCacheTtlMinutes { get; set; }
        
        /// <summary>
        /// List cache TTL (in minutes)
        /// null = use value from higher configuration
        /// </summary>
        public int? ListCacheTtlMinutes { get; set; }
        
        // === LOADING LIMITS ===
        
        /// <summary>
        /// Maximum object loading depth
        /// null = use value from higher configuration
        /// </summary>
        public int? MaxLoadDepth { get; set; }
        
        /// <summary>
        /// Maximum tree depth
        /// null = use value from higher configuration
        /// </summary>
        public int? MaxTreeDepth { get; set; }
        
        // === PERFORMANCE ===
        
        // === SECURITY ===
        
        /// <summary>
        /// Always check permissions on load
        /// null = use value from higher configuration
        /// </summary>
        public bool? AlwaysCheckPermissionsOnLoad { get; set; }
        
        /// <summary>
        /// Always check permissions on save
        /// null = use value from higher configuration
        /// </summary>
        public bool? AlwaysCheckPermissionsOnSave { get; set; }
        
        // === API QUOTAS ===
        
        /// <summary>
        /// Maximum number of requests per minute
        /// null = no limits or use value from higher configuration
        /// </summary>
        public int? MaxRequestsPerMinute { get; set; }
        
        /// <summary>
        /// Maximum batch operation size
        /// null = use value from higher configuration
        /// </summary>
        public int? MaxBatchSize { get; set; }
        
        // === STRATEGIES ===
        
        /// <summary>
        /// How a save writes the Props of an object (DeleteInsert or ChangeTracking)
        /// null = use value from higher configuration
        /// </summary>
        public PropsSaveStrategy? PropsSaveStrategy { get; set; }
        
        // === METADATA ===
        
        /// <summary>
        /// Configuration description
        /// </summary>
        public string? Description { get; set; }
        
        /// <summary>
        /// Configuration priority (for roles)
        /// Higher priority means more important configuration during merging
        /// User configurations are always applied last
        /// </summary>
        public int Priority { get; set; } = 0;
    }
}

