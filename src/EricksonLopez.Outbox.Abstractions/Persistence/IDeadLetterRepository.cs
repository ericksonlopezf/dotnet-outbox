// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace EricksonLopez.Outbox.Persistence;

/// <summary>
/// Defines a contract for dead-letter queue storage operations.
/// </summary>
public interface IDeadLetterRepository
{
    /// <summary>
    /// Persists a dead-lettered message.
    /// </summary>
    /// <param name="message">The dead-lettered message to persist.</param>
    /// <param name="transaction">The optional transaction context. If <see langword="null"/>, the repository opens its own connection and auto-commits.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) persistence operation.</returns>
    ValueTask InsertAsync(
        DeadLetterMessage message,
        IOutboxTransactionContext? transaction = default,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Retrieves a page of dead-lettered messages for inspection or replay.
    /// </summary>
    /// <param name="limit">The maximum number of records to return.</param>
    /// <param name="after">The cursor indicating to return records dead-lettered after this timestamp.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains the retrieved page of dead-lettered messages.
    /// </returns>
    ValueTask<IReadOnlyList<DeadLetterMessage>> GetAsync(
        int limit = 100,
        DateTimeOffset? after = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Deletes a dead-lettered message by its unique identifier.
    /// </summary>
    /// <param name="id">The unique identifier of the dead-lettered message to delete.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) deletion operation.</returns>
    ValueTask DeleteAsync(
        Guid id,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Purges all dead-lettered messages older than the specified timestamp.
    /// </summary>
    /// <param name="olderThan">The timestamp threshold; messages older than this value will be purged.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) purge operation.</returns>
    ValueTask PurgeAsync(
        DateTimeOffset olderThan,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Gets a value indicating whether this is a first-party (built-in) implementation.
    /// </summary>
    bool IsFirstPartyImplementation => false;
}
