// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Contracts;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Serialization;
using MediatR;
using Microsoft.Extensions.DependencyInjection;

namespace EricksonLopez.Outbox.MediatR;

/// <summary>
/// Provides a MediatR <see cref="INotificationPublisher"/> implementation that routes outbox
/// notifications using their concrete runtime type to <see cref="IOutbox"/> within an active transaction,
/// while dispatching to in-process handlers.
/// </summary>
/// <remarks>
/// Legacy non-AOT MediatR compatibility adapter per ADR-036; prefer <c>EricksonLopez.Outbox.Mediator</c> for NativeAOT workloads.
/// </remarks>
public sealed class OutboxNotificationPublisher : INotificationPublisher
{
    private static readonly ConcurrentDictionary<Type, bool> HasOutboxAttributeCache = new();
    private static readonly ConcurrentDictionary<Type, Func<IOutbox, INotification, IOutboxTransactionContext, CancellationToken, ValueTask>> StoreInvokers = new();

    private readonly IOutbox _outbox;
    private readonly IOutboxTransactionContextAccessor? _transactionAccessor;
    private readonly IOutboxMessageTypeResolver? _typeResolver;
    private readonly IOutboxTransactionContext? _transactionContext;

    /// <summary>
    /// Initializes a new instance of the <see cref="OutboxNotificationPublisher"/> class.
    /// </summary>
    /// <param name="outbox">The outbox instance used to persist integration messages.</param>
    /// <param name="transactionContext">The explicit active transaction context.</param>
    /// <exception cref="ArgumentNullException"><paramref name="outbox"/> is <see langword="null"/>.</exception>
    public OutboxNotificationPublisher(
        IOutbox outbox,
        IOutboxTransactionContext? transactionContext)
        : this(outbox, transactionAccessor: null, typeResolver: null, transactionContext: transactionContext)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="OutboxNotificationPublisher"/> class.
    /// </summary>
    /// <param name="outbox">The outbox instance used to persist integration messages.</param>
    /// <param name="transactionAccessor">The optional ambient transaction context accessor.</param>
    /// <param name="typeResolver">The optional message type resolver.</param>
    /// <param name="transactionContext">The optional explicit active transaction context.</param>
    /// <exception cref="ArgumentNullException"><paramref name="outbox"/> is <see langword="null"/>.</exception>
    [ActivatorUtilitiesConstructor]
    public OutboxNotificationPublisher(
        IOutbox outbox,
        IOutboxTransactionContextAccessor? transactionAccessor = null,
        IOutboxMessageTypeResolver? typeResolver = null,
        IOutboxTransactionContext? transactionContext = null)
    {
        _outbox = outbox ?? throw new ArgumentNullException(nameof(outbox));
        _transactionAccessor = transactionAccessor;
        _typeResolver = typeResolver;
        _transactionContext = transactionContext;
    }

    /// <summary>
    /// Publishes a MediatR notification, persisting it into the transactional outbox when marked as an outbox message before invoking in-process handlers.
    /// </summary>
    /// <param name="handlerExecutors">The collection of handler executor callbacks for the notification.</param>
    /// <param name="notification">The notification instance being published.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous publish operation.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="handlerExecutors"/> or <paramref name="notification"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException">The notification is an outbox message, but no active <see cref="IOutboxTransactionContext"/> is available.</exception>
    public async Task Publish(
        IEnumerable<NotificationHandlerExecutor> handlerExecutors,
        INotification notification,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(handlerExecutors);
        ArgumentNullException.ThrowIfNull(notification);

        var notificationType = notification.GetType();
        bool isOutboxMessage = (_typeResolver is not null && _typeResolver.TryGetAlias(notificationType, out _))
            || HasOutboxAttributeCache.GetOrAdd(
                notificationType,
                static t => Attribute.IsDefined(t, typeof(OutboxMessageAttribute)));

        if (isOutboxMessage)
        {
            var txContext = _transactionContext ?? _transactionAccessor?.Current
                ?? throw new InvalidOperationException(
                    $"Cannot store MediatR notification '{notificationType.Name}' in the outbox because no active IOutboxTransactionContext is available.");

            await StoreTypedAsync(_outbox, notification, notificationType, txContext, cancellationToken).ConfigureAwait(false);
        }

        foreach (var handler in handlerExecutors)
        {
            await handler.HandlerCallback(notification, cancellationToken).ConfigureAwait(false);
        }
    }

    private static ValueTask StoreTypedAsync(
        IOutbox outbox,
        INotification notification,
        Type runtimeType,
        IOutboxTransactionContext txContext,
        CancellationToken cancellationToken)
    {
        var invoker = StoreInvokers.GetOrAdd(runtimeType, static t =>
        {
            var method = typeof(OutboxNotificationPublisher)
                .GetMethod(nameof(StoreCoreAsync), BindingFlags.NonPublic | BindingFlags.Static)!
                .MakeGenericMethod(t);

            return method.CreateDelegate<Func<IOutbox, INotification, IOutboxTransactionContext, CancellationToken, ValueTask>>();
        });

        return invoker(outbox, notification, txContext, cancellationToken);
    }

    private static ValueTask StoreCoreAsync<TConcrete>(
        IOutbox outbox,
        INotification notification,
        IOutboxTransactionContext txContext,
        CancellationToken cancellationToken)
        where TConcrete : notnull, INotification =>
        outbox.StoreAsync((TConcrete)notification, txContext, cancellationToken);
}
