// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Persistence;
using NServiceBus;
using NServiceBus.Pipeline;

namespace EricksonLopez.Outbox.NServiceBus;

/// <summary>
/// Provides an NServiceBus pipeline behavior that captures outgoing published and sent messages within an active
/// transaction, persists them using their concrete runtime type into <see cref="IOutbox"/>, and short-circuits
/// immediate transport dispatch so publication occurs exclusively post-commit.
/// </summary>
public sealed class OutboxPublishBehavior : Behavior<IOutgoingLogicalMessageContext>
{
    private static readonly ConcurrentDictionary<Type, Func<IOutbox, object, IOutboxTransactionContext, OutboxMessageMetadata, CancellationToken, ValueTask>> StoreInvokers = new();

    private readonly IOutbox _outbox;
    private readonly IOutboxTransactionContextAccessor? _transactionAccessor;

    /// <summary>
    /// Initializes a new instance of the <see cref="OutboxPublishBehavior"/> class.
    /// </summary>
    /// <param name="outbox">The outbox instance used to persist messages.</param>
    /// <param name="transactionAccessor">The optional ambient transaction context accessor.</param>
    /// <exception cref="ArgumentNullException"><paramref name="outbox"/> is <see langword="null"/>.</exception>
    public OutboxPublishBehavior(
        IOutbox outbox,
        IOutboxTransactionContextAccessor? transactionAccessor = null)
    {
        _outbox = outbox ?? throw new ArgumentNullException(nameof(outbox));
        _transactionAccessor = transactionAccessor;
    }

    /// <summary>
    /// Intercepts outgoing NServiceBus logical messages, storing them into the transactional outbox when an active transaction context is present or forwarding them to the next pipeline step otherwise.
    /// </summary>
    /// <param name="context">The outgoing logical message pipeline context.</param>
    /// <param name="next">The delegate invoking the next behavior in the NServiceBus pipeline.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous pipeline step execution.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="context"/> or <paramref name="next"/> is <see langword="null"/>.</exception>
    public override async Task Invoke(IOutgoingLogicalMessageContext context, Func<Task> next)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(next);

        IOutboxTransactionContext? transactionContext = null;
        if (context.Extensions is not null)
        {
            context.Extensions.TryGet(out transactionContext);
        }

        transactionContext ??= _transactionAccessor?.Current;

        if (transactionContext is not null)
        {
            var messageInstance = context.Message.Instance;
            if (messageInstance is not null)
            {
                var runtimeType = messageInstance.GetType();
                var metadata = ExtractMetadata(context);
                await StoreRuntimeMessageAsync(
                    _outbox,
                    messageInstance,
                    runtimeType,
                    transactionContext,
                    metadata,
                    context.CancellationToken).ConfigureAwait(false);
                return;
            }
        }

        await next().ConfigureAwait(false);
    }

    private static OutboxMessageMetadata ExtractMetadata(IOutgoingLogicalMessageContext context)
    {
        string? correlationId = null;
        string? causationId = null;
        var entries = new List<MetadataEntry>();

        bool hasMessageIdHeader = false;
        if (context.Headers is { Count: > 0 } headers)
        {
            headers.TryGetValue(Headers.CorrelationId, out correlationId);
            headers.TryGetValue(Headers.RelatedTo, out causationId);

            foreach (var kvp in headers)
            {
                if (kvp.Key is not null && kvp.Value is not null)
                {
                    if (string.Equals(kvp.Key, Headers.MessageId, StringComparison.Ordinal))
                    {
                        hasMessageIdHeader = true;
                    }

                    entries.Add(new MetadataEntry(kvp.Key, kvp.Value));
                }
            }
        }

        if (!hasMessageIdHeader && !string.IsNullOrWhiteSpace(context.MessageId))
        {
            entries.Add(new MetadataEntry(Headers.MessageId, context.MessageId));
        }

        return new OutboxMessageMetadata(
            correlationId: correlationId,
            causationId: causationId,
            messageType: null,
            entries: entries.ToArray());
    }

    private static ValueTask StoreRuntimeMessageAsync(
        IOutbox outbox,
        object instance,
        Type runtimeType,
        IOutboxTransactionContext txContext,
        OutboxMessageMetadata metadata,
        CancellationToken cancellationToken)
    {
        var invoker = StoreInvokers.GetOrAdd(runtimeType, static t =>
        {
            var method = typeof(OutboxPublishBehavior)
                .GetMethod(nameof(StoreTypedCoreAsync), BindingFlags.NonPublic | BindingFlags.Static)!
                .MakeGenericMethod(t);

            return method.CreateDelegate<Func<IOutbox, object, IOutboxTransactionContext, OutboxMessageMetadata, CancellationToken, ValueTask>>();
        });

        return invoker(outbox, instance, txContext, metadata, cancellationToken);
    }

    private static ValueTask StoreTypedCoreAsync<TMessage>(
        IOutbox outbox,
        object instance,
        IOutboxTransactionContext txContext,
        OutboxMessageMetadata metadata,
        CancellationToken cancellationToken)
        where TMessage : notnull =>
        outbox.StoreAsync((TMessage)instance, txContext, metadata, deliverAt: null, cancellationToken);
}
