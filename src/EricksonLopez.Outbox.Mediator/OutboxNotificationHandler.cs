// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Mediator;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Serialization;
using Microsoft.Extensions.DependencyInjection;

namespace EricksonLopez.Outbox.Mediator;

/// <summary>
/// Provides a Native AOT-safe mediator notification handler that routes notifications registered in
/// <see cref="IOutboxMessageTypeResolver"/> to the transactional outbox (<see cref="IOutbox"/>).
/// </summary>
/// <typeparam name="TNotification">The notification type.</typeparam>
public sealed class OutboxNotificationHandler<TNotification> : INotificationHandler<TNotification>
    where TNotification : INotification
{
    private readonly IOutbox _outbox;
    private readonly IOutboxMessageTypeResolver? _typeResolver;
    private readonly IOutboxTransactionContextAccessor? _transactionAccessor;
    private readonly IOutboxTransactionContext? _transactionContext;

    /// <summary>
    /// Initializes a new instance of the <see cref="OutboxNotificationHandler{TNotification}"/> class.
    /// </summary>
    /// <param name="outbox">The outbox instance used to persist messages.</param>
    /// <param name="transactionContext">The explicit active transaction context.</param>
    /// <exception cref="ArgumentNullException"><paramref name="outbox"/> is <see langword="null"/>.</exception>
    public OutboxNotificationHandler(
        IOutbox outbox,
        IOutboxTransactionContext? transactionContext)
        : this(outbox, typeResolver: null, transactionAccessor: null, transactionContext: transactionContext)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="OutboxNotificationHandler{TNotification}"/> class.
    /// </summary>
    /// <param name="outbox">The outbox instance used to persist messages.</param>
    /// <param name="typeResolver">The optional message type resolver used to check whether <typeparamref name="TNotification"/> is a registered outbox message without runtime reflection.</param>
    /// <param name="transactionAccessor">The optional ambient transaction context accessor.</param>
    /// <param name="transactionContext">The optional explicit transaction context.</param>
    /// <exception cref="ArgumentNullException"><paramref name="outbox"/> is <see langword="null"/>.</exception>
    [ActivatorUtilitiesConstructor]
    public OutboxNotificationHandler(
        IOutbox outbox,
        IOutboxMessageTypeResolver? typeResolver = null,
        IOutboxTransactionContextAccessor? transactionAccessor = null,
        IOutboxTransactionContext? transactionContext = null)
    {
        _outbox = outbox ?? throw new ArgumentNullException(nameof(outbox));
        _typeResolver = typeResolver;
        _transactionAccessor = transactionAccessor;
        _transactionContext = transactionContext;
    }

    /// <summary>
    /// Handles the specified mediator notification by storing it into the transactional outbox when registered or when an active transaction context is available.
    /// </summary>
    /// <param name="notification">The notification instance to process.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) notification handling operation.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="notification"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException"><typeparamref name="TNotification"/> is registered as an outbox message, but no active <see cref="IOutboxTransactionContext"/> is available.</exception>
    public async ValueTask Handle(TNotification notification, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(notification);

        if (_typeResolver is not null)
        {
            if (!_typeResolver.TryGetAlias(typeof(TNotification), out _))
            {
                return;
            }

            var txContext = _transactionContext ?? _transactionAccessor?.Current
                ?? throw new InvalidOperationException(
                    $"Cannot store mediator notification '{typeof(TNotification).Name}' into the outbox because no active IOutboxTransactionContext was found.");

            await _outbox.StoreAsync(notification, txContext, cancellationToken).ConfigureAwait(false);
            return;
        }

        var fallbackTx = _transactionContext ?? _transactionAccessor?.Current;
        if (fallbackTx is not null)
        {
            await _outbox.StoreAsync(notification, fallbackTx, cancellationToken).ConfigureAwait(false);
        }
    }
}
