// Copyright © Erickson Lopez. MIT License.
using System;
using Microsoft.Extensions.DependencyInjection;

namespace EricksonLopez.Inbox.PostgreSql;

/// <summary>
/// Provides dependency injection registration extensions for <see cref="PostgreSqlInboxStore"/> and <see cref="PostgreSqlInboxDeadLetterStore"/>.
/// </summary>
public static class PostgreSqlInboxServiceCollectionExtensions
{
    /// <summary>
    /// Registers <see cref="PostgreSqlInboxStore"/> and <see cref="PostgreSqlInboxDeadLetterStore"/> as singleton implementations of
    /// <see cref="IInboxStore"/> and <see cref="IInboxDeadLetterStore"/>.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="configure">Optional configuration delegate for <see cref="PostgreSqlInboxOptions"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddPostgreSqlInbox(
        this IServiceCollection services,
        Action<PostgreSqlInboxOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        if (configure is not null)
        {
            services.Configure(configure);
        }
        else
        {
            services.AddOptions<PostgreSqlInboxOptions>();
        }

        services.AddSingleton<PostgreSqlInboxStore>();
        services.AddSingleton<IInboxStore>(sp => sp.GetRequiredService<PostgreSqlInboxStore>());
        services.AddSingleton<PostgreSqlInboxDeadLetterStore>();
        services.AddSingleton<IInboxDeadLetterStore>(sp => sp.GetRequiredService<PostgreSqlInboxDeadLetterStore>());
        return services;
    }
}
