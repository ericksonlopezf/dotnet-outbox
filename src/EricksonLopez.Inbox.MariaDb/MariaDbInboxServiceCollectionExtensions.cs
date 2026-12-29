// Copyright © Erickson Lopez. MIT License.
using System;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using MySqlConnector;

namespace EricksonLopez.Inbox.MariaDb;

/// <summary>
/// Provides dependency injection registration extensions for <see cref="MariaDbInboxStore"/>.
/// </summary>
public static class MariaDbInboxServiceCollectionExtensions
{
    /// <summary>
    /// Registers <see cref="MariaDbInboxStore"/> as the singleton <see cref="IInboxStore"/> implementation.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="configure">Optional configuration delegate for <see cref="MariaDbInboxOptions"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddMariaDbInbox(
        this IServiceCollection services,
        Action<MariaDbInboxOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        if (configure is not null)
        {
            services.Configure(configure);
        }
        else
        {
            services.AddOptions<MariaDbInboxOptions>();
        }

        services.AddSingleton<MariaDbInboxStore>();
        services.AddSingleton<IInboxStore>(sp => sp.GetRequiredService<MariaDbInboxStore>());
        return services;
    }

    /// <summary>
    /// Registers <see cref="MariaDbInboxStore"/> with the specified connection string.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="connectionString">The MariaDB connection string.</param>
    /// <param name="configure">Optional configuration delegate for <see cref="MariaDbInboxOptions"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> or <paramref name="connectionString"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="connectionString"/> is empty or white space.</exception>
    public static IServiceCollection AddMariaDbInbox(
        this IServiceCollection services,
        string connectionString,
        Action<MariaDbInboxOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);

        return services.AddMariaDbInbox(options =>
        {
            options.ConnectionString = connectionString;
            configure?.Invoke(options);
        });
    }

    /// <summary>
    /// Registers <see cref="MariaDbInboxStore"/> using a custom <see cref="MySqlConnection"/> factory.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="connectionFactory">The connection factory delegate.</param>
    /// <param name="configure">Optional configuration delegate for <see cref="MariaDbInboxOptions"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> or <paramref name="connectionFactory"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddMariaDbInbox(
        this IServiceCollection services,
        Func<IServiceProvider, MySqlConnection> connectionFactory,
        Action<MariaDbInboxOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(connectionFactory);

        if (configure is not null)
        {
            services.Configure(configure);
        }
        else
        {
            services.AddOptions<MariaDbInboxOptions>();
        }

        services.AddSingleton(sp => new MariaDbInboxStore(
            () => connectionFactory(sp),
            sp.GetService<IOptions<MariaDbInboxOptions>>(),
            sp.GetService<TimeProvider>()));
        services.AddSingleton<IInboxStore>(sp => sp.GetRequiredService<MariaDbInboxStore>());
        return services;
    }
}
