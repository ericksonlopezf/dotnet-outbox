// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Outbox;

/// <summary>
/// Defines the contract for buffering integration messages in memory during command or pre-commit domain event execution
/// so they can be flushed atomically inside the active database transaction prior to <c>CommitAsync</c>.
/// </summary>
public interface IOutboxCollector
{
    /// <summary>
    /// Gets the number of buffered messages currently awaiting pre-commit persistence.
    /// </summary>
    int PendingCount { get; }

    /// <summary>
    /// Stages a strongly-typed integration message for pre-commit transactional persistence.
    /// </summary>
    /// <typeparam name="TMessage">The concrete integration message type (serialized without runtime reflection).</typeparam>
    /// <param name="message">The non-null message payload.</param>
    /// <param name="metadata">Optional correlation, causation, tenant, company, and custom headers.</param>
    /// <param name="deliverAt">Optional scheduled UTC delivery timestamp.</param>
    void Enqueue<TMessage>(
        TMessage message,
        OutboxMessageMetadata metadata = default,
        DateTimeOffset? deliverAt = null) where TMessage : notnull;

    /// <summary>
    /// Discards all buffered messages (invoked upon transaction rollback or exception).
    /// </summary>
    void Clear();
}
