// Copyright © Erickson Lopez. MIT License.
using System;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using MySqlConnector;

namespace EricksonLopez.Inbox.MySql;

/// <summary>
/// Provides dependency injection registration extensions for <see cref="MySqlInboxStore"/>.
/// </summary>
public static class MySqlInboxServiceCollectionExtensions
{
    /// <summary>
    /// Registers <see cref="MySqlInboxStore"/> as the singleton <see cref="IInboxStore"/> implementation.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="configure">Optional configuration delegate for <see cref="MySqlInboxOptions"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddMySqlInbox(
        this IServiceCollection services,
        Action<MySqlInboxOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        if (configure is not null)
        {
            services.Configure(configure);
        }
        else
        {
            services.AddOptions<MySqlInboxOptions>();
        }

        services.AddSingleton<MySqlInboxStore>();
        services.AddSingleton<IInboxStore>(sp => sp.GetRequiredService<MySqlInboxStore>());
        return services;
    }

    /// <summary>
    /// Registers <see cref="MySqlInboxStore"/> with the specified connection string.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="connectionString">The MySQL connection string.</param>
    /// <param name="configure">Optional configuration delegate for <see cref="MySqlInboxOptions"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> or <paramref name="connectionString"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="connectionString"/> is empty or white space.</exception>
    public static IServiceCollection AddMySqlInbox(
        this IServiceCollection services,
        string connectionString,
        Action<MySqlInboxOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);

        return services.AddMySqlInbox(options =>
        {
            options.ConnectionString = connectionString;
            configure?.Invoke(options);
        });
    }

    /// <summary>
    /// Registers <see cref="MySqlInboxStore"/> using a custom <see cref="MySqlConnection"/> factory.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="connectionFactory">The connection factory delegate.</param>
    /// <param name="configure">Optional configuration delegate for <see cref="MySqlInboxOptions"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> or <paramref name="connectionFactory"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddMySqlInbox(
        this IServiceCollection services,
        Func<IServiceProvider, MySqlConnection> connectionFactory,
        Action<MySqlInboxOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(connectionFactory);

        if (configure is not null)
        {
            services.Configure(configure);
        }
        else
        {
            services.AddOptions<MySqlInboxOptions>();
        }

        services.AddSingleton(sp => new MySqlInboxStore(
            () => connectionFactory(sp),
            sp.GetService<IOptions<MySqlInboxOptions>>(),
            sp.GetService<TimeProvider>()));
        services.AddSingleton<IInboxStore>(sp => sp.GetRequiredService<MySqlInboxStore>());
        return services;
    }
}
