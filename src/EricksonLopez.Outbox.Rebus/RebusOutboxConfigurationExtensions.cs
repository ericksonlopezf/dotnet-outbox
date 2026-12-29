// Copyright © Erickson Lopez. MIT License.
using System;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Rebus.Config;
using Rebus.Pipeline;
using Rebus.Pipeline.Send;

namespace EricksonLopez.Outbox.Rebus;

/// <summary>
/// Provides configuration extension methods for integrating the outbox with Rebus.
/// </summary>
public static class RebusOutboxConfigurationExtensions
{
    /// <summary>
    /// Configures the Rebus pipeline to use the transactional outbox step with a direct <see cref="IOutbox"/> instance.
    /// </summary>
    /// <param name="configurer">The options configurer.</param>
    /// <param name="outbox">The outbox instance.</param>
    /// <exception cref="ArgumentNullException"><paramref name="configurer"/> or <paramref name="outbox"/> is <see langword="null"/>.</exception>
    public static void EnableTransactionalOutbox(this OptionsConfigurer configurer, IOutbox outbox)
    {
        EnableTransactionalOutbox(configurer, outbox, transactionAccessor: null);
    }

    /// <summary>
    /// Configures the Rebus pipeline to use the transactional outbox step with a direct <see cref="IOutbox"/> instance and ambient transaction accessor.
    /// </summary>
    /// <param name="configurer">The options configurer.</param>
    /// <param name="outbox">The outbox instance.</param>
    /// <param name="transactionAccessor">The optional ambient transaction context accessor.</param>
    /// <exception cref="ArgumentNullException"><paramref name="configurer"/> or <paramref name="outbox"/> is <see langword="null"/>.</exception>
    public static void EnableTransactionalOutbox(
        this OptionsConfigurer configurer,
        IOutbox outbox,
        IOutboxTransactionContextAccessor? transactionAccessor)
    {
        ArgumentNullException.ThrowIfNull(configurer);
        ArgumentNullException.ThrowIfNull(outbox);

        configurer.Decorate<IPipeline>(c =>
        {
            var pipeline = c.Get<IPipeline>();
            var step = new OutboxOutgoingStep(outbox, transactionAccessor);
            return new PipelineStepInjector(pipeline)
                .OnSend(step, PipelineRelativePosition.Before, typeof(SendOutgoingMessageStep));
        });
    }

    /// <summary>
    /// Configures the Rebus pipeline to resolve scoped <see cref="IOutbox"/> instances per send operation via <see cref="IServiceProvider"/>,
    /// avoiding captive scoped dependency lifetimes inside Rebus's singleton pipeline.
    /// </summary>
    /// <param name="configurer">The options configurer.</param>
    /// <param name="serviceProvider">The root or host service provider.</param>
    /// <exception cref="ArgumentNullException"><paramref name="configurer"/> or <paramref name="serviceProvider"/> is <see langword="null"/>.</exception>
    public static void EnableTransactionalOutbox(
        this OptionsConfigurer configurer,
        IServiceProvider serviceProvider)
    {
        ArgumentNullException.ThrowIfNull(configurer);
        ArgumentNullException.ThrowIfNull(serviceProvider);

        var scopeFactory = serviceProvider.GetRequiredService<IServiceScopeFactory>();
        var transactionAccessor = serviceProvider.GetService<IOutboxTransactionContextAccessor>();
        EnableTransactionalOutbox(configurer, scopeFactory, transactionAccessor);
    }

    /// <summary>
    /// Configures the Rebus pipeline to resolve scoped <see cref="IOutbox"/> instances per send operation via <see cref="IServiceScopeFactory"/>.
    /// </summary>
    /// <param name="configurer">The options configurer.</param>
    /// <param name="scopeFactory">The service scope factory.</param>
    /// <param name="transactionAccessor">The optional ambient transaction context accessor.</param>
    /// <exception cref="ArgumentNullException"><paramref name="configurer"/> or <paramref name="scopeFactory"/> is <see langword="null"/>.</exception>
    public static void EnableTransactionalOutbox(
        this OptionsConfigurer configurer,
        IServiceScopeFactory scopeFactory,
        IOutboxTransactionContextAccessor? transactionAccessor = null)
    {
        ArgumentNullException.ThrowIfNull(configurer);
        ArgumentNullException.ThrowIfNull(scopeFactory);

        configurer.Decorate<IPipeline>(c =>
        {
            var pipeline = c.Get<IPipeline>();
            var step = new OutboxOutgoingStep(scopeFactory, transactionAccessor);
            return new PipelineStepInjector(pipeline)
                .OnSend(step, PipelineRelativePosition.Before, typeof(SendOutgoingMessageStep));
        });
    }
}
