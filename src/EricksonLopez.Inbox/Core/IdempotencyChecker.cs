// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox.Persistence;

namespace EricksonLopez.Inbox.Core;

/// <summary>
/// Provides the default two-phase implementation of <see cref="IIdempotencyChecker"/>.
/// </summary>
public sealed class IdempotencyChecker : IIdempotencyChecker
{
    private readonly IInboxStore _inboxStore;
    private readonly IInboxConsumerFilter _consumerFilter;

    /// <summary>
    /// Creates an <see cref="IdempotencyChecker"/> delegating lookup queries to <paramref name="inboxStore"/> and fenced execution to <paramref name="consumerFilter"/>.
    /// </summary>
    /// <param name="inboxStore">Persistent store queried by <see cref="HasProcessedAsync"/>.</param>
    /// <param name="consumerFilter">Lease-fenced filter coordinating <see cref="ExecuteIdempotentlyAsync"/>.</param>
    /// <exception cref="ArgumentNullException"><paramref name="inboxStore"/> or <paramref name="consumerFilter"/> is <see langword="null"/>.</exception>
    public IdempotencyChecker(
        IInboxStore inboxStore,
        IInboxConsumerFilter consumerFilter)
    {
        _inboxStore = inboxStore ?? throw new ArgumentNullException(nameof(inboxStore));
        _consumerFilter = consumerFilter ?? throw new ArgumentNullException(nameof(consumerFilter));
    }

    /// <inheritdoc/>
    public ValueTask<bool> HasProcessedAsync(
        string messageId,
        string consumerName,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messageId);
        ArgumentNullException.ThrowIfNull(consumerName);

        return _inboxStore.HasBeenProcessedAsync(messageId, consumerName, cancellationToken);
    }

    /// <inheritdoc/>
    public ValueTask<bool> ExecuteIdempotentlyAsync(
        string messageId,
        string consumerName,
        Func<CancellationToken, ValueTask> handler,
        IInboxTransactionContext? transaction = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messageId);
        ArgumentNullException.ThrowIfNull(consumerName);
        ArgumentNullException.ThrowIfNull(handler);

        return _consumerFilter.ExecuteIdempotentlyAsync(messageId, consumerName, handler, transaction, cancellationToken);
    }
}
