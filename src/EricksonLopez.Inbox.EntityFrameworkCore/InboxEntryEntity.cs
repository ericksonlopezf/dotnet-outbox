// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Inbox.EntityFrameworkCore;

/// <summary>
/// Represents an Entity Framework Core persistence entity for a two-phase consumer inbox deduplication record.
/// </summary>
public sealed class InboxEntryEntity
{
    /// <summary>
    /// Gets or sets the unique incoming message or event identifier.
    /// </summary>
    public string MessageId { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the logical name of the consumer or handler processing the message.
    /// </summary>
    public string ConsumerName { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the two-phase lifecycle status of the inbox entry.
    /// </summary>
    public InboxEntryStatus Status { get; set; } = InboxEntryStatus.InProgress;

    /// <summary>
    /// Gets or sets the UTC expiration timestamp of the active <see cref="InboxEntryStatus.InProgress"/> lease, or <see langword="null"/> once completed.
    /// </summary>
    public DateTimeOffset? LockedUntil { get; set; }

    /// <summary>
    /// Gets or sets the timestamp when the message was claimed or processed.
    /// </summary>
    public DateTimeOffset ProcessedAt { get; set; }
}
