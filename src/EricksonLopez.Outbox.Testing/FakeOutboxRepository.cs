// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Persistence;

namespace EricksonLopez.Outbox.Testing;

/// <summary>
/// Provides a test double for <see cref="IOutboxRepository"/> that stores outbox messages in memory with monotonic fencing.
/// </summary>
public sealed class FakeOutboxRepository : IOutboxRepository
{
    private readonly InMemoryOutboxStoreRepository _inner;

    /// <summary>
    /// Initializes a new instance of the <see cref="FakeOutboxRepository"/> class.
    /// </summary>
    /// <param name="timeProvider">Optional time provider for deterministic testing.</param>
    public FakeOutboxRepository(TimeProvider? timeProvider = null)
    {
        _inner = new InMemoryOutboxStoreRepository(timeProvider);
    }

    /// <summary>
    /// Gets the underlying <see cref="InMemoryOutboxStoreRepository"/> for state inspection in tests.
    /// </summary>
    public InMemoryOutboxStoreRepository Inner => _inner;

    /// <inheritdoc />
    public ValueTask InsertAsync(OutboxMessage record, IOutboxTransactionContext transaction, CancellationToken cancellationToken = default)
        => _inner.InsertAsync(record, transaction, cancellationToken);

    /// <inheritdoc />
    public ValueTask InsertBatchAsync(ReadOnlyMemory<OutboxMessage> records, IOutboxTransactionContext transaction, CancellationToken cancellationToken = default)
        => _inner.InsertBatchAsync(records, transaction, cancellationToken);

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<OutboxMessage>> FetchPendingAsync(int batchSize, CancellationToken cancellationToken = default)
        => _inner.FetchPendingAsync(batchSize, cancellationToken);

    /// <inheritdoc />
    public ValueTask MarkAsDispatchedAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken cancellationToken = default)
        => _inner.MarkAsDispatchedAsync(messages, cancellationToken);

    /// <inheritdoc />
    public ValueTask MarkAsFailedAsync(IReadOnlyList<OutboxMessage> messages, string error, bool isDeadLetter = false, CancellationToken cancellationToken = default)
        => _inner.MarkAsFailedAsync(messages, error, isDeadLetter, cancellationToken);

    /// <inheritdoc />
    public ValueTask<int> ReclaimStaleMessagesAsync(TimeSpan staleTimeout, CancellationToken cancellationToken = default)
        => _inner.ReclaimStaleMessagesAsync(staleTimeout, cancellationToken);

    /// <inheritdoc />
    public ValueTask<int> RenewLeaseAsync(IReadOnlyList<OutboxMessage> messages, TimeSpan leaseExtension, CancellationToken cancellationToken = default)
        => _inner.RenewLeaseAsync(messages, leaseExtension, cancellationToken);

    /// <inheritdoc />
    public ValueTask ReleaseInFlightAsync(IReadOnlyList<OutboxMessage> messages, DateTimeOffset? deliverAt = null, CancellationToken cancellationToken = default)
        => _inner.ReleaseInFlightAsync(messages, deliverAt, cancellationToken);

    /// <inheritdoc />
    public ValueTask<long> GetPendingCountAsync(CancellationToken cancellationToken = default)
        => _inner.GetPendingCountAsync(cancellationToken);

    /// <inheritdoc />
    public ValueTask<OutboxMessage?> GetMessageAsync(Guid id, CancellationToken cancellationToken = default)
        => _inner.GetMessageAsync(id, cancellationToken);

    /// <inheritdoc />
    public ValueTask<OutboxMessage?> GetMessageAsync(Guid id, DateTimeOffset? createdAtHint, CancellationToken cancellationToken = default)
        => _inner.GetMessageAsync(id, createdAtHint, cancellationToken);

    /// <inheritdoc />
    public ValueTask<int> PurgeDispatchedMessagesAsync(DateTimeOffset cutoff, int batchSize = 1000, CancellationToken cancellationToken = default)
        => _inner.PurgeDispatchedMessagesAsync(cutoff, batchSize, cancellationToken);
}
