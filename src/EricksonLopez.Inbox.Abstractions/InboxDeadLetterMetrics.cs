// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;

namespace EricksonLopez.Inbox;

/// <summary>
/// Represents aggregated operational health metrics for consumer Inbox and Dead-Letter Queue tables.
/// </summary>
/// <param name="DeadLetterCount">Total quarantined entries currently in the DLQ.</param>
/// <param name="PendingInboxCount">Unprocessed entries currently awaiting execution in the primary inbox.</param>
/// <param name="FailedInboxCount">Primary inbox entries with <c>retry_count &gt; 0</c> or non-null error awaiting retry.</param>
/// <param name="OldestDeadLetterAt">Timestamp of the oldest quarantined DLQ message, or <see langword="null"/> when empty.</param>
/// <param name="DeadLettersByMessageType">Breakdown of quarantined DLQ entries grouped by <c>message_type</c>.</param>
public sealed record InboxDeadLetterMetrics(
    long DeadLetterCount,
    long PendingInboxCount,
    long FailedInboxCount,
    DateTimeOffset? OldestDeadLetterAt,
    IReadOnlyDictionary<string, long> DeadLettersByMessageType);
