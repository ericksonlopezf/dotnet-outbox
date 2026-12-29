// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox.Persistence;

namespace EricksonLopez.Inbox;

/// <summary>
/// Defines two-phase lease-fenced persistence operations for claiming, finalizing, releasing, querying, and purging consumer inbox entries.
/// </summary>
public interface IInboxStore
{
    /// <summary>
    /// Atomically attempts to claim processing ownership of an incoming message for a specific consumer.
    /// </summary>
    /// <remarks>
    /// <list type="bullet">
    /// <item><description>If no record exists, inserts an <see cref="InboxEntryStatus.InProgress"/> entry with <c>locked_until = ProcessedAt + leaseDuration</c> and returns <see cref="InboxClaimResult.Claimed"/>.</description></item>
    /// <item><description>If an <see cref="InboxEntryStatus.InProgress"/> record exists whose <c>locked_until</c> has expired, atomically steals the lease and returns <see cref="InboxClaimResult.Claimed"/>.</description></item>
    /// <item><description>If an <see cref="InboxEntryStatus.InProgress"/> record exists with an active lease, returns <see cref="InboxClaimResult.AlreadyInProgress"/>.</description></item>
    /// <item><description>If a <see cref="InboxEntryStatus.Completed"/> record exists, returns <see cref="InboxClaimResult.AlreadyCompleted"/>.</description></item>
    /// </list>
    /// </remarks>
    /// <param name="entry">The inbox entry to claim.</param>
    /// <param name="leaseDuration">The duration of the in-progress execution lease.</param>
    /// <param name="transaction">An optional database transaction context to enlist the operation in.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains the atomic <see cref="InboxClaimResult"/> outcome.
    /// </returns>
    ValueTask<InboxClaimResult> TryClaimAsync(
        IInboxEntry entry,
        TimeSpan leaseDuration,
        IInboxTransactionContext? transaction = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Transitions a claimed <see cref="InboxEntryStatus.InProgress"/> inbox entry to <see cref="InboxEntryStatus.Completed"/> and clears its lease.
    /// </summary>
    /// <param name="messageId">The message identifier.</param>
    /// <param name="consumerName">The consumer name.</param>
    /// <param name="transaction">An optional database transaction context to enlist the completion in.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains <see langword="true"/> if the entry was transitioned to completed; otherwise, <see langword="false"/>.
    /// </returns>
    ValueTask<bool> CompleteAsync(
        string messageId,
        string consumerName,
        IInboxTransactionContext? transaction = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Releases an <see cref="InboxEntryStatus.InProgress"/> claim when the handler faults, allowing immediate redelivery retry without waiting for lease expiration.
    /// </summary>
    /// <remarks>
    /// Implementations must never delete an entry that has already reached <see cref="InboxEntryStatus.Completed"/>.
    /// </remarks>
    /// <param name="messageId">The message identifier.</param>
    /// <param name="consumerName">The consumer name.</param>
    /// <param name="transaction">An optional database transaction context.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains <see langword="true"/> if an in-progress entry existed and was released; otherwise, <see langword="false"/>.
    /// </returns>
    ValueTask<bool> ReleaseAsync(
        string messageId,
        string consumerName,
        IInboxTransactionContext? transaction = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Determines whether the message has already reached <see cref="InboxEntryStatus.Completed"/> for the specified consumer.
    /// </summary>
    /// <param name="messageId">The message identifier.</param>
    /// <param name="consumerName">The consumer name.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains <see langword="true"/> if the message is completed; otherwise, <see langword="false"/>.
    /// </returns>
    ValueTask<bool> HasBeenProcessedAsync(
        string messageId,
        string consumerName,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Purges completed inbox entries older than the specified timestamp threshold.
    /// </summary>
    /// <param name="olderThan">The timestamp threshold; completed entries strictly older than this value will be purged.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains the number of purged entries.
    /// </returns>
    ValueTask<int> PurgeExpiredEntriesAsync(
        DateTimeOffset olderThan,
        CancellationToken cancellationToken = default);
}
