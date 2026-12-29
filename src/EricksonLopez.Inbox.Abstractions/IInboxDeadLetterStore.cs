// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace EricksonLopez.Inbox;

/// <summary>
/// Defines the administrative store contract for inspecting, recording, replaying, purging, and measuring consumer Inbox Dead-Letter Queue (DLQ) messages.
/// </summary>
public interface IInboxDeadLetterStore
{
    /// <summary>
    /// Quarantines a failed message in the Dead-Letter Queue.
    /// </summary>
    /// <param name="entry">The dead-letter entry describing the failed message and failure diagnostics.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) quarantine operation.</returns>
    ValueTask RecordDeadLetterAsync(
        InboxDeadLetterEntry entry,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Retrieves quarantined DLQ messages ordered by most recent failure first.
    /// </summary>
    /// <param name="limit">The maximum number of entries to return. The default is <c>100</c>.</param>
    /// <param name="offset">The zero-based number of entries to skip for pagination. The default is <c>0</c>.</param>
    /// <param name="messageType">An optional message type filter, or <see langword="null"/> to include all types.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains a read-only list of matching <see cref="InboxDeadLetterEntry"/> records; never <see langword="null"/>.
    /// </returns>
    ValueTask<IReadOnlyList<InboxDeadLetterEntry>> GetDeadLettersAsync(
        int limit = 100,
        int offset = 0,
        string? messageType = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Retrieves a single quarantined DLQ message by its identifier.
    /// </summary>
    /// <param name="id">The unique message identifier.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains the matching <see cref="InboxDeadLetterEntry"/>, or <see langword="null"/> if not found.
    /// </returns>
    ValueTask<InboxDeadLetterEntry?> GetByIdAsync(
        Guid id,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Atomically moves a quarantined DLQ message back into the active inbox for reprocessing, resetting retry state.
    /// </summary>
    /// <param name="id">The unique identifier of the dead-letter entry to replay.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains <see langword="true"/> if the entry existed and was replayed; otherwise, <see langword="false"/>.
    /// </returns>
    ValueTask<bool> ReplayAsync(
        Guid id,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Atomically moves a batch of quarantined DLQ messages back into the active inbox for reprocessing.
    /// </summary>
    /// <param name="ids">The collection of dead-letter entry identifiers to replay.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains the number of entries replayed.
    /// </returns>
    ValueTask<int> ReplayBatchAsync(
        IReadOnlyCollection<Guid> ids,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Permanently deletes quarantined DLQ messages matching optional age and message-type filters.
    /// </summary>
    /// <param name="failedBefore">An optional exclusive UTC cutoff; entries that failed strictly before this timestamp are deleted.</param>
    /// <param name="messageType">An optional message type filter, or <see langword="null"/> to purge across all message types.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains the number of purged entries.
    /// </returns>
    ValueTask<int> PurgeAsync(
        DateTimeOffset? failedBefore = null,
        string? messageType = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Computes live operational health metrics across the consumer Inbox and Dead-Letter Queue.
    /// </summary>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains the aggregated <see cref="InboxDeadLetterMetrics"/> snapshot.
    /// </returns>
    ValueTask<InboxDeadLetterMetrics> GetMetricsAsync(
        CancellationToken cancellationToken = default);
}
