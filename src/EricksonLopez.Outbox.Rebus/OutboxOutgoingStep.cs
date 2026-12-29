// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Rebus.Messages;
using Rebus.Pipeline;
using Rebus.Pipeline.Send;

namespace EricksonLopez.Outbox.Rebus;

/// <summary>
/// Provides a Rebus outgoing pipeline step that captures messages within an active transaction,
/// persists them using their concrete runtime type into <see cref="IOutbox"/>, and short-circuits
/// immediate transport dispatch so publication occurs exclusively post-commit.
/// </summary>
public sealed class OutboxOutgoingStep : IOutgoingStep
{
    private static readonly ConcurrentDictionary<Type, Func<IOutbox, object, IOutboxTransactionContext, OutboxMessageMetadata, CancellationToken, ValueTask>> StoreInvokers = new();

    private readonly IOutbox? _outbox;
    private readonly IServiceScopeFactory? _scopeFactory;
    private readonly IOutboxTransactionContextAccessor? _transactionAccessor;

    /// <summary>
    /// Initializes a new instance of the <see cref="OutboxOutgoingStep"/> class using a direct <see cref="IOutbox"/> instance.
    /// </summary>
    /// <param name="outbox">The outbox instance.</param>
    /// <param name="transactionAccessor">The optional ambient transaction context accessor.</param>
    /// <exception cref="ArgumentNullException"><paramref name="outbox"/> is <see langword="null"/>.</exception>
    public OutboxOutgoingStep(
        IOutbox outbox,
        IOutboxTransactionContextAccessor? transactionAccessor = null)
    {
        _outbox = outbox ?? throw new ArgumentNullException(nameof(outbox));
        _transactionAccessor = transactionAccessor;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="OutboxOutgoingStep"/> class using an <see cref="IServiceScopeFactory"/>
    /// so scoped <see cref="IOutbox"/> instances are resolved cleanly per outgoing operation without captive lifetime issues.
    /// </summary>
    /// <param name="scopeFactory">The service scope factory used to resolve scoped <see cref="IOutbox"/> instances.</param>
    /// <param name="transactionAccessor">The optional ambient transaction context accessor.</param>
    /// <exception cref="ArgumentNullException"><paramref name="scopeFactory"/> is <see langword="null"/>.</exception>
    public OutboxOutgoingStep(
        IServiceScopeFactory scopeFactory,
        IOutboxTransactionContextAccessor? transactionAccessor = null)
    {
        _scopeFactory = scopeFactory ?? throw new ArgumentNullException(nameof(scopeFactory));
        _transactionAccessor = transactionAccessor;
    }

    /// <summary>
    /// Processes an outgoing Rebus message step, persisting the message to the transactional outbox when an active transaction context exists or forwarding it to the next pipeline step otherwise.
    /// </summary>
    /// <param name="context">The outgoing Rebus pipeline step context.</param>
    /// <param name="next">The delegate invoking the next step in the Rebus send pipeline.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous pipeline step execution.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="context"/> or <paramref name="next"/> is <see langword="null"/>.</exception>
    public async Task Process(OutgoingStepContext context, Func<Task> next)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(next);

        var txContext = context.Load<IOutboxTransactionContext>() ?? _transactionAccessor?.Current;
        if (txContext is not null)
        {
            var message = context.Load<Message>();
            if (message?.Body is { } body)
            {
                var metadata = ExtractMetadata(context, message);
                var runtimeType = body.GetType();

                if (_outbox is not null)
                {
                    await StoreRuntimeBodyAsync(_outbox, body, runtimeType, txContext, metadata, CancellationToken.None).ConfigureAwait(false);
                }
                else
                {
                    await using var scope = _scopeFactory!.CreateAsyncScope();
                    var scopedOutbox = scope.ServiceProvider.GetRequiredService<IOutbox>();
                    await StoreRuntimeBodyAsync(scopedOutbox, body, runtimeType, txContext, metadata, CancellationToken.None).ConfigureAwait(false);
                }

                return;
            }
        }

        await next().ConfigureAwait(false);
    }

    private static OutboxMessageMetadata ExtractMetadata(OutgoingStepContext context, Message message)
    {
        string? correlationId = null;
        string? causationId = null;
        var entries = new List<MetadataEntry>();

        if (message.Headers is { Count: > 0 } headers)
        {
            headers.TryGetValue(Headers.CorrelationId, out correlationId);
            headers.TryGetValue(Headers.InReplyTo, out causationId);

            foreach (var kvp in headers)
            {
                if (kvp.Key is not null && kvp.Value is not null)
                {
                    entries.Add(new MetadataEntry(kvp.Key, kvp.Value));
                }
            }
        }

        var destinations = context.Load<DestinationAddresses>();
        if (destinations is not null)
        {
            var joined = string.Join(";", destinations);
            if (!string.IsNullOrEmpty(joined))
            {
                entries.Add(new MetadataEntry("rbs2-destinations", joined));
            }
        }

        return new OutboxMessageMetadata(
            correlationId: correlationId,
            causationId: causationId,
            messageType: null,
            entries: entries.ToArray());
    }

    private static ValueTask StoreRuntimeBodyAsync(
        IOutbox outbox,
        object body,
        Type runtimeType,
        IOutboxTransactionContext txContext,
        OutboxMessageMetadata metadata,
        CancellationToken cancellationToken)
    {
        var invoker = StoreInvokers.GetOrAdd(runtimeType, static t =>
        {
            var method = typeof(OutboxOutgoingStep)
                .GetMethod(nameof(StoreTypedCoreAsync), BindingFlags.NonPublic | BindingFlags.Static)!
                .MakeGenericMethod(t);

            return method.CreateDelegate<Func<IOutbox, object, IOutboxTransactionContext, OutboxMessageMetadata, CancellationToken, ValueTask>>();
        });

        return invoker(outbox, body, txContext, metadata, cancellationToken);
    }

    private static ValueTask StoreTypedCoreAsync<TMessage>(
        IOutbox outbox,
        object body,
        IOutboxTransactionContext txContext,
        OutboxMessageMetadata metadata,
        CancellationToken cancellationToken)
        where TMessage : notnull =>
        outbox.StoreAsync((TMessage)body, txContext, metadata, deliverAt: null, cancellationToken);
}
