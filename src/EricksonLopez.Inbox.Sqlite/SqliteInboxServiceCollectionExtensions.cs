// Copyright © Erickson Lopez. MIT License.
using System;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Inbox.Sqlite;

/// <summary>
/// Provides dependency injection registration extensions for <see cref="SqliteInboxStore"/>.
/// </summary>
public static class SqliteInboxServiceCollectionExtensions
{
    /// <summary>
    /// Registers <see cref="SqliteInboxStore"/> as the singleton <see cref="IInboxStore"/> implementation.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="configure">Optional configuration delegate for <see cref="SqliteInboxOptions"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddSqliteInbox(
        this IServiceCollection services,
        Action<SqliteInboxOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        if (configure is not null)
        {
            services.Configure(configure);
        }
        else
        {
            services.AddOptions<SqliteInboxOptions>();
        }

        services.AddSingleton<SqliteInboxStore>();
        services.AddSingleton<IInboxStore>(sp => sp.GetRequiredService<SqliteInboxStore>());
        return services;
    }

    /// <summary>
    /// Registers <see cref="SqliteInboxStore"/> with the specified connection string.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="connectionString">The SQLite connection string.</param>
    /// <param name="configure">Optional configuration delegate for <see cref="SqliteInboxOptions"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> or <paramref name="connectionString"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="connectionString"/> is empty or white space.</exception>
    public static IServiceCollection AddSqliteInbox(
        this IServiceCollection services,
        string connectionString,
        Action<SqliteInboxOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);

        return services.AddSqliteInbox(options =>
        {
            options.ConnectionString = connectionString;
            configure?.Invoke(options);
        });
    }

    /// <summary>
    /// Registers <see cref="SqliteInboxStore"/> using a custom <see cref="SqliteConnection"/> factory.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="connectionFactory">The connection factory delegate.</param>
    /// <param name="configure">Optional configuration delegate for <see cref="SqliteInboxOptions"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> or <paramref name="connectionFactory"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddSqliteInbox(
        this IServiceCollection services,
        Func<IServiceProvider, SqliteConnection> connectionFactory,
        Action<SqliteInboxOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(connectionFactory);

        if (configure is not null)
        {
            services.Configure(configure);
        }
        else
        {
            services.AddOptions<SqliteInboxOptions>();
        }

        services.AddSingleton(sp => new SqliteInboxStore(
            () => connectionFactory(sp),
            sp.GetService<IOptions<SqliteInboxOptions>>(),
            sp.GetService<TimeProvider>()));
        services.AddSingleton<IInboxStore>(sp => sp.GetRequiredService<SqliteInboxStore>());
        return services;
    }
}
