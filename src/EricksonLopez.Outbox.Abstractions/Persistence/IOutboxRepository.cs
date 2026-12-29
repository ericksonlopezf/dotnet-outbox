// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace EricksonLopez.Outbox.Persistence;

/// <summary>
/// Defines the storage engine contract for transactional outbox persistence, lease-fenced claiming,
/// active lease renewal, and lifecycle management.
/// </summary>
public interface IOutboxRepository
{
    /// <summary>
    /// Inserts a single message into the outbox table atomically within the specified transaction.
    /// </summary>
    /// <param name="record">The message to insert into the outbox.</param>
    /// <param name="transaction">The context representing the active database transaction.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) insert operation.</returns>
    ValueTask InsertAsync(
        OutboxMessage record,
        IOutboxTransactionContext transaction,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Inserts a batch of messages into the outbox table atomically within the specified transaction.
    /// </summary>
    /// <param name="records">The batch of messages to insert.</param>
    /// <param name="transaction">The context representing the active database transaction.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) batch insert operation.</returns>
    ValueTask InsertBatchAsync(
        ReadOnlyMemory<OutboxMessage> records,
        IOutboxTransactionContext transaction,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Atomically claims a batch of eligible pending or failed messages, transitioning them to <see cref="OutboxMessageStatus.InFlight"/>,
    /// assigning the repository instance owner identifier, and incrementing their monotonic <see cref="OutboxMessage.FencingToken"/>.
    /// </summary>
    /// <param name="batchSize">The maximum number of messages to retrieve.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains the batch of claimed in-flight messages.
    /// </returns>
    ValueTask<IReadOnlyList<OutboxMessage>> FetchPendingAsync(
        int batchSize,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Atomically marks the specified claimed messages as dispatched, fenced by owner identifier and <see cref="OutboxMessage.FencingToken"/>.
    /// </summary>
    /// <param name="messages">The collection of claimed messages to mark as dispatched.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) dispatch marking operation.</returns>
    ValueTask MarkAsDispatchedAsync(
        IReadOnlyList<OutboxMessage> messages,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Atomically marks the specified claimed messages as failed or dead-lettered, fenced by owner identifier and <see cref="OutboxMessage.FencingToken"/>.
    /// </summary>
    /// <param name="messages">The collection of claimed messages that failed to process.</param>
    /// <param name="error">The sanitized error message describing the failure.</param>
    /// <param name="isDeadLetter"><see langword="true"/> to transition permanently to <see cref="OutboxMessageStatus.DeadLettered"/>; otherwise <see langword="false"/>.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) failure marking operation.</returns>
    ValueTask MarkAsFailedAsync(
        IReadOnlyList<OutboxMessage> messages,
        string error,
        bool isDeadLetter = false,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Reclaims messages that have remained in the <see cref="OutboxMessageStatus.InFlight"/> state past their lease expiration or stale timeout.
    /// </summary>
    /// <param name="staleTimeout">The duration after which an unrenewed in-flight message is considered abandoned.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains the number of messages reclaimed or transitioned to dead-lettered.
    /// </returns>
    ValueTask<int> ReclaimStaleMessagesAsync(
        TimeSpan staleTimeout,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Renews the active lease timestamp for in-flight messages currently owned by this worker instance, fenced by owner identifier and <see cref="OutboxMessage.FencingToken"/>.
    /// </summary>
    /// <param name="messages">The in-flight messages whose lease should be extended.</param>
    /// <param name="leaseExtension">The duration by which to extend the lease from the current UTC time.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains the number of in-flight messages whose lease was successfully renewed.
    /// </returns>
    ValueTask<int> RenewLeaseAsync(
        IReadOnlyList<OutboxMessage> messages,
        TimeSpan leaseExtension,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Releases claimed in-flight messages back to <see cref="OutboxMessageStatus.Pending"/> without incrementing their retry count, fenced by owner identifier and <see cref="OutboxMessage.FencingToken"/>.
    /// </summary>
    /// <param name="messages">The in-flight messages to release back to pending.</param>
    /// <param name="deliverAt">An optional UTC timestamp before which the messages should not be re-fetched.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) release operation.</returns>
    ValueTask ReleaseInFlightAsync(
        IReadOnlyList<OutboxMessage> messages,
        DateTimeOffset? deliverAt = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Retrieves the count of messages awaiting processing in <see cref="OutboxMessageStatus.Pending"/> or <see cref="OutboxMessageStatus.Failed"/>.
    /// </summary>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains the pending message count.
    /// </returns>
    ValueTask<long> GetPendingCountAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Retrieves a single outbox message by its unique identifier, regardless of its current state.
    /// </summary>
    /// <param name="id">The unique identifier of the message to retrieve.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains the <see cref="OutboxMessage"/> if found; otherwise, <see langword="null"/>.
    /// </returns>
    ValueTask<OutboxMessage?> GetMessageAsync(
        Guid id,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Retrieves a single outbox message by its unique identifier with an optional <paramref name="createdAtHint"/> for partition pruning.
    /// </summary>
    /// <param name="id">The unique identifier of the message to retrieve.</param>
    /// <param name="createdAtHint">Optional creation timestamp hint for range-partitioned deployments.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains the <see cref="OutboxMessage"/> if found; otherwise, <see langword="null"/>.
    /// </returns>
    ValueTask<OutboxMessage?> GetMessageAsync(
        Guid id,
        DateTimeOffset? createdAtHint,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Purges soft-deleted <see cref="OutboxMessageStatus.Dispatched"/> messages processed strictly prior to <paramref name="cutoff"/>.
    /// </summary>
    /// <param name="cutoff">The cutoff timestamp; dispatched messages older than this value are deleted.</param>
    /// <param name="batchSize">The maximum number of rows to delete in a single batch.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains the number of purged rows.
    /// </returns>
    ValueTask<int> PurgeDispatchedMessagesAsync(
        DateTimeOffset cutoff,
        int batchSize = 1000,
        CancellationToken cancellationToken = default);
}
