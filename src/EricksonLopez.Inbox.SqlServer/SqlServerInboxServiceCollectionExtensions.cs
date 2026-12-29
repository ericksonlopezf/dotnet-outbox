// Copyright © Erickson Lopez. MIT License.
using System;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Inbox.SqlServer;

/// <summary>
/// Provides dependency injection registration extensions for <see cref="SqlServerInboxStore"/>.
/// </summary>
public static class SqlServerInboxServiceCollectionExtensions
{
    /// <summary>
    /// Registers <see cref="SqlServerInboxStore"/> as the singleton <see cref="IInboxStore"/> implementation.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="configure">Optional configuration delegate for <see cref="SqlServerInboxOptions"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddSqlServerInbox(
        this IServiceCollection services,
        Action<SqlServerInboxOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        if (configure is not null)
        {
            services.Configure(configure);
        }
        else
        {
            services.AddOptions<SqlServerInboxOptions>();
        }

        services.AddSingleton<SqlServerInboxStore>();
        services.AddSingleton<IInboxStore>(sp => sp.GetRequiredService<SqlServerInboxStore>());
        return services;
    }

    /// <summary>
    /// Registers <see cref="SqlServerInboxStore"/> with the specified connection string.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="connectionString">The SQL Server connection string.</param>
    /// <param name="configure">Optional configuration delegate for <see cref="SqlServerInboxOptions"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> or <paramref name="connectionString"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="connectionString"/> is empty or white space.</exception>
    public static IServiceCollection AddSqlServerInbox(
        this IServiceCollection services,
        string connectionString,
        Action<SqlServerInboxOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);

        return services.AddSqlServerInbox(options =>
        {
            options.ConnectionString = connectionString;
            configure?.Invoke(options);
        });
    }

    /// <summary>
    /// Registers <see cref="SqlServerInboxStore"/> using a custom <see cref="SqlConnection"/> factory.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="connectionFactory">The connection factory delegate.</param>
    /// <param name="configure">Optional configuration delegate for <see cref="SqlServerInboxOptions"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> or <paramref name="connectionFactory"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddSqlServerInbox(
        this IServiceCollection services,
        Func<IServiceProvider, SqlConnection> connectionFactory,
        Action<SqlServerInboxOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(connectionFactory);

        if (configure is not null)
        {
            services.Configure(configure);
        }
        else
        {
            services.AddOptions<SqlServerInboxOptions>();
        }

        services.AddSingleton(sp => new SqlServerInboxStore(
            () => connectionFactory(sp),
            sp.GetService<IOptions<SqlServerInboxOptions>>(),
            sp.GetService<TimeProvider>()));
        services.AddSingleton<IInboxStore>(sp => sp.GetRequiredService<SqlServerInboxStore>());
        return services;
    }
}
