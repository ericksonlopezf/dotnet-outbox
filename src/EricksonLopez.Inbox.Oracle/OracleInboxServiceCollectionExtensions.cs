// Copyright © Erickson Lopez. MIT License.
using System;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Oracle.ManagedDataAccess.Client;

namespace EricksonLopez.Inbox.Oracle;

/// <summary>
/// Provides dependency injection registration extensions for <see cref="OracleInboxStore"/>.
/// </summary>
public static class OracleInboxServiceCollectionExtensions
{
    /// <summary>
    /// Registers <see cref="OracleInboxStore"/> as the singleton <see cref="IInboxStore"/> implementation.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="configure">Optional configuration delegate for <see cref="OracleInboxOptions"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddOracleInbox(
        this IServiceCollection services,
        Action<OracleInboxOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        if (configure is not null)
        {
            services.Configure(configure);
        }
        else
        {
            services.AddOptions<OracleInboxOptions>();
        }

        services.AddSingleton<OracleInboxStore>();
        services.AddSingleton<IInboxStore>(sp => sp.GetRequiredService<OracleInboxStore>());
        return services;
    }

    /// <summary>
    /// Registers <see cref="OracleInboxStore"/> with the specified connection string.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="connectionString">The Oracle Database connection string.</param>
    /// <param name="configure">Optional configuration delegate for <see cref="OracleInboxOptions"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> or <paramref name="connectionString"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="connectionString"/> is empty or white space.</exception>
    public static IServiceCollection AddOracleInbox(
        this IServiceCollection services,
        string connectionString,
        Action<OracleInboxOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);

        return services.AddOracleInbox(options =>
        {
            options.ConnectionString = connectionString;
            configure?.Invoke(options);
        });
    }

    /// <summary>
    /// Registers <see cref="OracleInboxStore"/> using a custom <see cref="OracleConnection"/> factory.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="connectionFactory">The connection factory delegate.</param>
    /// <param name="configure">Optional configuration delegate for <see cref="OracleInboxOptions"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> or <paramref name="connectionFactory"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddOracleInbox(
        this IServiceCollection services,
        Func<IServiceProvider, OracleConnection> connectionFactory,
        Action<OracleInboxOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(connectionFactory);

        if (configure is not null)
        {
            services.Configure(configure);
        }
        else
        {
            services.AddOptions<OracleInboxOptions>();
        }

        services.AddSingleton(sp => new OracleInboxStore(
            () => connectionFactory(sp),
            sp.GetService<IOptions<OracleInboxOptions>>(),
            sp.GetService<TimeProvider>()));
        services.AddSingleton<IInboxStore>(sp => sp.GetRequiredService<OracleInboxStore>());
        return services;
    }
}
