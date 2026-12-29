// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Inbox;

/// <summary>
/// Represents an entry in the consumer inbox for two-phase deduplication and idempotency tracking.
/// </summary>
public interface IInboxEntry
{
    /// <summary>
    /// Gets the unique incoming message or event identifier.
    /// </summary>
    string MessageId { get; }

    /// <summary>
    /// Gets the logical name of the consumer or handler processing the message.
    /// </summary>
    string ConsumerName { get; }

    /// <summary>
    /// Gets the timestamp when the message was claimed or completed.
    /// </summary>
    DateTimeOffset ProcessedAt { get; }

    /// <summary>
    /// Gets the lifecycle status of the inbox entry.
    /// </summary>
    InboxEntryStatus Status { get; }

    /// <summary>
    /// Gets the UTC expiration timestamp of the active <see cref="InboxEntryStatus.InProgress"/> lease, or <see langword="null"/> once completed.
    /// </summary>
    DateTimeOffset? LockedUntil { get; }
}
