// Copyright © Erickson Lopez. MIT License.
using System;
using System.Linq;
using EricksonLopez.Inbox.Configuration;
using EricksonLopez.Inbox.Core;
using EricksonLopez.Inbox.Hosting;
using EricksonLopez.Inbox.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Inbox;

/// <summary>
/// Provides extension methods for <see cref="IServiceCollection"/> to configure the Inbox deduplication and idempotency subsystem.
/// </summary>
public static class InboxServiceCollectionExtensions
{
    /// <summary>
    /// Registers core Inbox services and the background cleanup worker in the specified <see cref="IServiceCollection"/>.
    /// </summary>
    /// <remarks>
    /// Registers <see cref="IInboxConsumerFilter"/>, <see cref="IIdempotencyChecker"/>, and <see cref="InboxCleanupBackgroundService"/>
    /// (with its <see cref="IHostedService"/> forwarding) as <see cref="ServiceLifetime.Singleton"/> services using <c>TryAdd</c> semantics
    /// so repeated calls are safe.
    /// </remarks>
    /// <param name="services">The service collection to add the Inbox registrations to.</param>
    /// <param name="configure">An optional configuration action for <see cref="InboxOptions"/>.</param>
    /// <returns>The same <paramref name="services"/> instance for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddInbox(
        this IServiceCollection services,
        Action<InboxOptions>? configure = null)
    {
        // Stryker disable once all 
        ArgumentNullException.ThrowIfNull(services);

        var optionsBuilder = services.AddOptions<InboxOptions>();
        if (configure != null)
        {
            optionsBuilder.Configure(configure);
        }

        services.TryAddSingleton<IInboxConsumerFilter, DefaultInboxConsumerFilter>();
        services.TryAddSingleton<IIdempotencyChecker, IdempotencyChecker>();

        if (!services.Any(d => d.ServiceType == typeof(InboxCleanupBackgroundService)))
        {
            services.AddSingleton(sp => new InboxCleanupBackgroundService(
                sp.GetRequiredService<IServiceScopeFactory>(),
                sp.GetRequiredService<IOptions<InboxOptions>>(),
                sp.GetService<ILogger<InboxCleanupBackgroundService>>(),
                sp.GetService<TimeProvider>()));
            services.AddSingleton<IHostedService>(sp => sp.GetRequiredService<InboxCleanupBackgroundService>());
        }

        return services;
    }

    /// <summary>
    /// Registers core Inbox services together with thread-safe in-memory store implementations.
    /// </summary>
    /// <remarks>
    /// Calls <see cref="AddInbox"/> and registers <see cref="InMemoryInboxStore"/> as <see cref="IInboxStore"/> and
    /// <see cref="InMemoryInboxDeadLetterStore"/> as <see cref="IInboxDeadLetterStore"/> with <see cref="ServiceLifetime.Singleton"/>
    /// lifetime using <c>TryAddSingleton</c>.
    /// </remarks>
    /// <param name="services">The service collection to add the Inbox registrations to.</param>
    /// <param name="configure">An optional configuration action for <see cref="InboxOptions"/>.</param>
    /// <returns>The same <paramref name="services"/> instance for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddInMemoryInbox(
        this IServiceCollection services,
        Action<InboxOptions>? configure = null)
    {
        // Stryker disable once all 
        ArgumentNullException.ThrowIfNull(services);

        services.AddInbox(configure);
        services.TryAddSingleton<IInboxStore, InMemoryInboxStore>();
        services.TryAddSingleton<IInboxDeadLetterStore, InMemoryInboxDeadLetterStore>();

        return services;
    }
}
