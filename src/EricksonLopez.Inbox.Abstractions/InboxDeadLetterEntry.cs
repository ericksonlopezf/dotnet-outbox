// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Inbox;

/// <summary>
/// Represents an unprocessable consumer inbox message quarantined in the Dead-Letter Queue (DLQ).
/// </summary>
/// <param name="Id">Unique message identifier.</param>
/// <param name="MessageType">Logical event/command type or consumer identifier.</param>
/// <param name="Payload">Serialized JSON message payload.</param>
/// <param name="ReceivedAt">UTC timestamp when the message originally arrived.</param>
/// <param name="RetryCount">Number of failed processing attempts before quarantine.</param>
/// <param name="FailedAt">UTC timestamp when the message was moved to the DLQ.</param>
/// <param name="Error">Last failure diagnostic message, if available.</param>
/// <param name="CompanyId">Optional multi-company RLS owner identifier.</param>
/// <param name="TenantId">Optional multi-tenant RLS owner identifier.</param>
public sealed record InboxDeadLetterEntry(
    Guid Id,
    string MessageType,
    string Payload,
    DateTimeOffset ReceivedAt,
    int RetryCount,
    DateTimeOffset FailedAt,
    string? Error = null,
    Guid? CompanyId = null,
    Guid? TenantId = null);
