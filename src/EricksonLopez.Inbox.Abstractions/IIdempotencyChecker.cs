// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox.Persistence;

namespace EricksonLopez.Inbox;

/// <summary>
/// Defines the contract for two-phase idempotency verification and execution of incoming messages.
/// </summary>
public interface IIdempotencyChecker
{
    /// <summary>
    /// Determines whether the message identified by <paramref name="messageId"/> has already reached <see cref="InboxEntryStatus.Completed"/> for <paramref name="consumerName"/>.
    /// </summary>
    /// <param name="messageId">The unique message identifier.</param>
    /// <param name="consumerName">The logical consumer or handler name.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains <see langword="true"/> if the message is completed; otherwise, <see langword="false"/>.
    /// </returns>
    ValueTask<bool> HasProcessedAsync(
        string messageId,
        string consumerName,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Executes the specified handler idempotently under two-phase inbox claim protection.
    /// </summary>
    /// <param name="messageId">The unique message identifier.</param>
    /// <param name="consumerName">The logical consumer or handler name.</param>
    /// <param name="handler">The message processing delegate.</param>
    /// <param name="transaction">An optional database transaction context shared with the handler.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains <see langword="true"/> if the message was claimed and executed; otherwise, <see langword="false"/> if it was already completed and skipped.
    /// </returns>
    /// <exception cref="InboxMessageInProgressException">Another worker holds an active, non-expired lease on the same message and consumer.</exception>
    ValueTask<bool> ExecuteIdempotentlyAsync(
        string messageId,
        string consumerName,
        Func<CancellationToken, ValueTask> handler,
        IInboxTransactionContext? transaction = null,
        CancellationToken cancellationToken = default);
}
