// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Events.Envelopes;
using EricksonLopez.Outbox.Persistence;

namespace EricksonLopez.Outbox.Events;

/// <summary>
/// Provides event publishing by atomically storing events into a transactional outbox.
/// </summary>
public sealed class OutboxEventPublisher : IEventPublisher
{
    private readonly IOutbox _outbox;
    private readonly IOutboxTransactionProvider _transactionProvider;

    /// <summary>
    /// Initializes a new instance of the <see cref="OutboxEventPublisher"/> class with the specified outbox service and transaction provider.
    /// </summary>
    /// <param name="outbox">The outbox persistence service.</param>
    /// <param name="transactionProvider">The optional transaction provider. If <see langword="null"/>, defaults to <see cref="NullOutboxTransactionProvider.Instance"/>.</param>
    /// <exception cref="ArgumentNullException"><paramref name="outbox"/> is <see langword="null"/>.</exception>
    public OutboxEventPublisher(
        IOutbox outbox,
        IOutboxTransactionProvider? transactionProvider = null)
    {
        _outbox = outbox ?? throw new ArgumentNullException(nameof(outbox));
        _transactionProvider = transactionProvider ?? NullOutboxTransactionProvider.Instance;
    }

    /// <summary>
    /// Publishes the specified domain event by atomically storing it into the transactional outbox within the active transaction context.
    /// </summary>
    /// <typeparam name="TEvent">The type of the event implementing <see cref="IEvent"/>.</typeparam>
    /// <param name="eventInstance">The event instance to store into the outbox.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) outbox persistence operation.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="eventInstance"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException">No active transaction context was provided by the configured <see cref="IOutboxTransactionProvider"/>.</exception>
    /// <exception cref="OperationCanceledException">Cancellation was requested before publishing began.</exception>
    public ValueTask PublishAsync<TEvent>(
        TEvent eventInstance,
        CancellationToken cancellationToken = default) where TEvent : IEvent
    {
        ArgumentNullException.ThrowIfNull(eventInstance);
        cancellationToken.ThrowIfCancellationRequested();

        var txContext = _transactionProvider.CurrentTransaction;
        if (txContext is null)
        {
            throw new InvalidOperationException(
                $"Cannot store event '{typeof(TEvent).Name}' ({eventInstance.Id}) into the outbox because no active transaction context was provided by '{_transactionProvider.GetType().Name}'.");
        }

        string? correlationId = null;
        string? causationId = null;
        string? tenantId = null;
        var entryList = new List<MetadataEntry>
        {
            new("x-event-id", eventInstance.Id.ToString())
        };

        if (eventInstance is IEventEnvelope envelope)
        {
            var envMeta = envelope.Metadata;
            correlationId = envMeta.CorrelationId.IsEmpty ? null : envMeta.CorrelationId.Value;
            causationId = envMeta.CausationId.IsEmpty ? null : envMeta.CausationId.Value;
            tenantId = envMeta.TenantId.IsEmpty ? null : envMeta.TenantId.Value;

            if (!string.IsNullOrWhiteSpace(envMeta.Source))
            {
                entryList.Add(new MetadataEntry("ce-source", envMeta.Source));
            }

            if (!string.IsNullOrWhiteSpace(envMeta.ContentType))
            {
                entryList.Add(new MetadataEntry("content-type", envMeta.ContentType));
            }

            foreach (var (key, value) in envMeta.CustomHeaders)
            {
                if (!string.IsNullOrWhiteSpace(key) &&
                    !string.Equals(key, "x-event-id", StringComparison.OrdinalIgnoreCase))
                {
                    entryList.Add(new MetadataEntry(key, value));
                }
            }
        }

        var metadata = new OutboxMessageMetadata(
            correlationId: correlationId,
            causationId: causationId,
            messageType: null,
            tenantId: tenantId,
            entries: entryList.ToArray());

        return _outbox.StoreAsync(
            eventInstance,
            txContext,
            metadata,
            deliverAt: null,
            cancellationToken);
    }
}
