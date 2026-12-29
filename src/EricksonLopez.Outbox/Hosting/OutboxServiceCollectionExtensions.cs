// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using EricksonLopez.Outbox.Dispatcher;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace EricksonLopez.Outbox.Hosting;

/// <summary>
/// Provides extension methods for registering and configuring <c>EricksonLopez.Outbox</c> services within an <see cref="IServiceCollection"/>.
/// </summary>
public static class OutboxServiceCollectionExtensions
{
    /// <summary>
    /// Registers all core Outbox services, including the producer API and optional dispatcher components.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Registration is idempotent: this method uses <c>TryAddSingleton</c>, <c>TryAddScoped</c>, and <c>TryAddEnumerable</c>
    /// internally, so calling it multiple times or alongside <see cref="AddOutboxDispatcher"/> will not create duplicate registrations.
    /// </para>
    /// <para>
    /// Producer-only pattern: call <c>AddOutbox</c> without calling <see cref="AddOutboxDispatcher"/> when this application
    /// only persists messages to the outbox database and leaves background dispatch to a separate worker process.
    /// </para>
    /// </remarks>
    /// <param name="services">The service collection to add the outbox services to.</param>
    /// <param name="configure">An optional action to configure the <see cref="OutboxOptions"/>.</param>
    /// <returns>The modified <see cref="IServiceCollection"/> for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddOutbox(
        this IServiceCollection services,
        Action<OutboxOptions>? configure = null)
    {
        var options = new OutboxOptions(services);
        configure?.Invoke(options);

        bool hasPreRegisteredPublisher = false;
        for (int i = 0; i < services.Count; i++)
        {
            if (services[i].ServiceType == typeof(IBrokerPublisher))
            {
                hasPreRegisteredPublisher = true;
                break;
            }
        }

        services.TryAddSingleton<IBrokerSelector>(sp =>
        {
            var defaultPublisher = options.DefaultPublisherFactory?.Invoke(sp)
                ?? (hasPreRegisteredPublisher ? sp.GetService<IBrokerPublisher>() : null);
            var routes = new Dictionary<string, IBrokerPublisher>(StringComparer.Ordinal);
            foreach (var kvp in options.Routes)
            {
                routes[kvp.Key] = kvp.Value(sp);
            }

            return new DefaultBrokerSelector(defaultPublisher, routes);
        });

        if (options.DefaultPublisherFactory != null)
        {
            services.TryAddSingleton<IBrokerPublisher>(options.DefaultPublisherFactory);
        }
        else if (options.Routes.Count > 0)
        {
            services.TryAddSingleton<IBrokerPublisher>(sp =>
                new SelectorBrokerPublisher(sp.GetRequiredService<IBrokerSelector>()));
        }

        // Ensure IOptions infrastructure and validators are registered
        services.AddOptions();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<Microsoft.Extensions.Options.IValidateOptions<OutboxDispatcherOptions>, OutboxDispatcherOptionsValidator>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<Microsoft.Extensions.Options.IValidateOptions<OutboxRuntimeOptions>, OutboxRuntimeOptionsValidator>());

        // Default implementation of IOutbox + pre-commit transaction collector & ambient accessors
        services.TryAddScoped<IOutbox, DefaultOutbox>();
        services.TryAddScoped<EricksonLopez.Outbox.Persistence.ScopedOutboxCollector>();
        services.TryAddScoped<IOutboxCollector>(static sp => sp.GetRequiredService<EricksonLopez.Outbox.Persistence.ScopedOutboxCollector>());
        services.TryAddScoped<EricksonLopez.Outbox.Persistence.IOutboxPreCommitFlusher>(static sp => sp.GetRequiredService<EricksonLopez.Outbox.Persistence.ScopedOutboxCollector>());
        services.TryAddSingleton<EricksonLopez.Outbox.Persistence.IOutboxTransactionContextAccessor, EricksonLopez.Outbox.Persistence.AmbientOutboxTransactionContextAccessor>();
        services.TryAddSingleton<IOutboxDispatchContextAccessor, EricksonLopez.Outbox.MultiTenancy.AmbientOutboxDispatchContextAccessor>();

        // Diagnostics
        // ISSUE-DI1 FIX: Extracted to shared private helper AddOutboxDiagnostics() below to
        // eliminate duplication with AddOutboxDispatcher's identical registration.
        OutboxServiceCollectionInternals.AddOutboxDiagnostics(services);

        // Register startup validator to fail fast if critical dependencies are missing.
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, OutboxStartupValidator>());

        // Provide TimeProvider for deterministic testing
        services.TryAddSingleton(TimeProvider.System);

        return services;
    }

    /// <summary>
    /// Explicitly registers and configures the Outbox dispatcher infrastructure and polling background services.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Registration is idempotent and safely co-exists with <see cref="AddOutbox"/>.
    /// </para>
    /// <para>
    /// Use when you need to provide specific configurations for the background dispatcher,
    /// such as max parallelism or batch sizes, distinct from the core outbox producer configuration.
    /// </para>
    /// <para>
    /// Concurrency note: the outbox relies on storage-level row locking (such as <c>FOR UPDATE SKIP LOCKED</c>)
    /// to coordinate multi-instance concurrent polling safely without requiring external leader election.
    /// </para>
    /// </remarks>
    /// <param name="services">The service collection to add the dispatcher services to.</param>
    /// <param name="configure">An optional action to configure the <see cref="OutboxDispatcherOptions"/>.</param>
    /// <returns>The modified <see cref="IServiceCollection"/> for chaining.</returns>
    public static IServiceCollection AddOutboxDispatcher(
        this IServiceCollection services,
        Action<OutboxDispatcherOptions>? configure = null)
    {
        if (configure != null)
        {
            services.Configure(configure);
        }
        else
        {
            services.AddOptions();
        }

        services.TryAddEnumerable(ServiceDescriptor.Singleton<Microsoft.Extensions.Options.IValidateOptions<OutboxDispatcherOptions>, OutboxDispatcherOptionsValidator>());

        // TryAdd* — idempotent if AddOutbox was called first
        services.TryAddSingleton<IOutboxDispatchContextAccessor, EricksonLopez.Outbox.MultiTenancy.AmbientOutboxDispatchContextAccessor>();
        services.TryAddSingleton<OutboxChannel>();
        services.TryAddSingleton<AdaptivePoller>();
        services.TryAddSingleton<IPollerWakeup>(sp => sp.GetRequiredService<AdaptivePoller>());
        var dispatcherAlreadyRegistered = System.Linq.Enumerable.Any(
            services,
            static d => d.ServiceType == typeof(OutboxDispatcherBackgroundService));
        services.TryAddSingleton<OutboxDispatcherBackgroundService>();
        if (!dispatcherAlreadyRegistered)
        {
            services.AddSingleton<IHostedService>(static sp => sp.GetRequiredService<OutboxDispatcherBackgroundService>());
        }

        // Provide TimeProvider for deterministic testing
        services.TryAddSingleton(TimeProvider.System);

        // ISSUE-DI1 FIX: Share the diagnostics registration helper instead of duplicating the TryAddSingleton line.
        OutboxServiceCollectionInternals.AddOutboxDiagnostics(services);

        return services;
    }
}



