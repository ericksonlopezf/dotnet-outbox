// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox.Persistence;

namespace EricksonLopez.Inbox;

/// <summary>
/// Defines the contract for two-phase consumer-side message deduplication and idempotent handler execution.
/// </summary>
public interface IInboxConsumerFilter
{
    /// <summary>
    /// Claims the incoming message key, executes <paramref name="handler"/>, and marks the entry completed,
    /// releasing the claim on fault or throwing <see cref="InboxMessageInProgressException"/> if another worker holds an active lease.
    /// </summary>
    /// <param name="messageId">The unique incoming message identifier.</param>
    /// <param name="consumerName">The logical consumer or handler name.</param>
    /// <param name="handler">The message processing delegate.</param>
    /// <param name="transaction">An optional database transaction context shared with the consumer handler.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains <see langword="true"/> if the message was claimed and handled; otherwise, <see langword="false"/> if it was already completed and skipped.
    /// </returns>
    /// <exception cref="InboxMessageInProgressException">Another worker holds an active, non-expired lease on the same message and consumer.</exception>
    ValueTask<bool> ExecuteIdempotentlyAsync(
        string messageId,
        string consumerName,
        Func<CancellationToken, ValueTask> handler,
        IInboxTransactionContext? transaction = null,
        CancellationToken cancellationToken = default);
}
