// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;

namespace EricksonLopez.Outbox.Persistence;

/// <summary>
/// Provides extension methods for <see cref="IOutboxRepository"/>.
/// </summary>
public static class OutboxRepositoryExtensions
{
    /// <summary>
    /// Marks a single message as failed without allocating a collection wrapper on the heap.
    /// </summary>
    /// <param name="repository">The outbox repository to update.</param>
    /// <param name="message">The message that failed to process.</param>
    /// <param name="error">The sanitized error message describing the failure.</param>
    /// <param name="isDeadLetter"><see langword="true"/> to mark the message as permanently failed (dead letter); otherwise, <see langword="false"/>.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) failure marking operation.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="repository"/> or <paramref name="message"/> is <see langword="null"/>.</exception>
    public static ValueTask MarkAsFailedAsync(
        this IOutboxRepository repository,
        OutboxMessage message,
        string error,
        bool isDeadLetter = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(repository);
        ArgumentNullException.ThrowIfNull(message);
        return repository.MarkAsFailedAsync(
            new SingleOutboxMessageList(message),
            error,
            isDeadLetter,
            cancellationToken);
    }
}
