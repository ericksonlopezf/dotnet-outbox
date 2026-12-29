// Copyright © Erickson Lopez. MIT License.
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;

namespace EricksonLopez.Outbox.Persistence;

/// <summary>
/// Defines the contract for flushing messages buffered in the scoped <see cref="IOutboxCollector"/> into the outbox database table
/// inside the active <see cref="DbTransaction"/> strictly before <c>CommitAsync</c> executes.
/// </summary>
public interface IOutboxPreCommitFlusher
{
    /// <summary>
    /// Persists all pending messages staged in the current scope into the active <paramref name="transaction"/> before commit.
    /// </summary>
    /// <param name="transaction">The active relational transaction context.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) flush operation.
    /// The result contains the number of outbox messages persisted in the batch.
    /// </returns>
    ValueTask<int> FlushBeforeCommitAsync(
        IOutboxTransactionContext transaction,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Persists all pending messages staged in the current scope into the active <paramref name="connection"/> and <paramref name="transaction"/> before commit.
    /// </summary>
    /// <param name="connection">The open database connection.</param>
    /// <param name="transaction">The active uncommitted database transaction.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) flush operation.
    /// The result contains the number of outbox messages persisted in the batch.
    /// </returns>
    ValueTask<int> FlushBeforeCommitAsync(
        DbConnection connection,
        DbTransaction transaction,
        CancellationToken cancellationToken = default);
}
