// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Persistence;

namespace EricksonLopez.Outbox.Storage.PostgreSql;

/// <summary>
/// Extends <see cref="IDeadLetterRepository"/> with PostgreSQL-specific atomic transfer and dead-letter handling capabilities.
/// </summary>
public interface IPostgreSqlDeadLetterRepository : IDeadLetterRepository
{
    /// <summary>
    /// Atomically moves a failed message from the outbox messages table to the dead-letter table in a single atomic database operation.
    /// </summary>
    /// <param name="messageId">The identifier of the message to move.</param>
    /// <param name="reason">The reason why the message was dead-lettered.</param>
    /// <param name="lastError">The last error message or exception details.</param>
    /// <param name="retryCount">The current retry count of the message.</param>
    /// <param name="transaction">The optional transaction context in which to enlist.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns><see langword="true"/> if the message was found and moved; <see langword="false"/> if not found.</returns>
    ValueTask<bool> MoveToDeadLetterAsync(
        Guid messageId,
        string reason,
        string? lastError,
        int retryCount,
        IOutboxTransactionContext? transaction = default,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Evaluates delivery failure against the configured maximum delivery retries.
    /// If retries exceed the threshold, atomically moves the message to the dead-letter table; otherwise updates the retry counter.
    /// </summary>
    /// <param name="messageId">The identifier of the message that failed delivery.</param>
    /// <param name="currentRetryCount">The current retry count prior to this failure.</param>
    /// <param name="reason">The reason for failure.</param>
    /// <param name="lastError">The error description.</param>
    /// <param name="transaction">The optional transaction context.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns><see langword="true"/> if the message was moved to dead-letter queue; <see langword="false"/> if scheduled for retry.</returns>
    ValueTask<bool> HandleFailedDeliveryAsync(
        Guid messageId,
        int currentRetryCount,
        string reason,
        string? lastError,
        IOutboxTransactionContext? transaction = default,
        CancellationToken cancellationToken = default);
}
