// Copyright © Erickson Lopez. MIT License.
using System;
using EricksonLopez.Outbox.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace EricksonLopez.Outbox.MassTransit;

/// <summary>
/// Provides dependency injection registration extensions for <see cref="MassTransitBrokerPublisher"/>.
/// </summary>
public static class MassTransitOutboxServiceCollectionExtensions
{
    /// <summary>
    /// Registers <see cref="MassTransitBrokerPublisher"/> as a singleton <see cref="IBrokerPublisher"/> backed by
    /// <see cref="IServiceScopeFactory"/> so scoped MassTransit <c>IPublishEndpoint</c> instances are resolved per dispatch without captive dependencies.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <returns>The modified service collection.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddOutboxMassTransitPublisher(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.TryAddSingleton<IBrokerPublisher>(static sp => new MassTransitBrokerPublisher(
            sp.GetRequiredService<IServiceScopeFactory>(),
            sp.GetService<IOutboxMessageTypeResolver>(),
            sp.GetService<IOutboxSerializer>()));

        return services;
    }
}
