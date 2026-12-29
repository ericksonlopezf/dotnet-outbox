// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Diagnostics;

namespace EricksonLopez.Outbox;

/// <summary>
/// Represents the core entity for a single message stored in the outbox database table.
/// </summary>
/// <param name="Id">The unique identifier of the outbox message.</param>
/// <param name="MessageType">The stable string alias representing the message type.</param>
/// <param name="Payload">The serialized message content.</param>
/// <param name="CorrelationId">The correlation identifier for distributed tracing.</param>
/// <param name="CausationId">The causation identifier for tracking the origin of the message.</param>
/// <param name="Headers">The serialized JSON representation of custom metadata headers.</param>
/// <param name="CreatedAt">The date and time when the message was originally stored in the outbox.</param>
/// <param name="ProcessedAt">The date and time when the message was successfully dispatched to the broker, if applicable.</param>
/// <param name="DeliverAt">The optional future timestamp before which the message must not be dispatched.</param>
/// <param name="Status">The current dispatch status of the message.</param>
/// <param name="RetryCount">The number of times this message has failed and been re-fetched from the database.</param>
/// <param name="Error">The last error message encountered during a failed dispatch attempt, if any.</param>
[DebuggerDisplay("{Id} | {MessageType} | {Status} | Retry={RetryCount} | Fence={FencingToken}")]
public sealed record OutboxMessage(
    Guid Id,
    string MessageType,
    ReadOnlyMemory<byte> Payload,
    string? CorrelationId,
    string? CausationId,
    ReadOnlyMemory<byte> Headers,
    DateTimeOffset CreatedAt,
    DateTimeOffset? ProcessedAt,
    DateTimeOffset? DeliverAt,
    OutboxMessageStatus Status,
    int RetryCount,
    string? Error)
{
    /// <summary>
    /// Gets optional metadata extensions for custom routing and transport enrichment.
    /// </summary>
    public IReadOnlyDictionary<string, string>? Extensions { get; init; }

    /// <summary>
    /// Gets the optional tenant identifier for multi-tenant deployments and routing.
    /// </summary>
    public string? TenantId { get; init; }

    /// <summary>
    /// Gets the optional holding company or organizational unit identifier when distinct from <see cref="TenantId"/>.
    /// </summary>
    public string? CompanyId { get; init; }

    /// <summary>
    /// Gets the monotonically increasing Kleppmann fencing token incremented atomically on every claim transition to <see cref="OutboxMessageStatus.InFlight"/>.
    /// </summary>
    public long FencingToken { get; init; }

    /// <inheritdoc/>
    public bool Equals(OutboxMessage? other)
    {
        if (other is null) return false;
        if (ReferenceEquals(this, other)) return true;

        return Id == other.Id &&
               MessageType == other.MessageType &&
               CorrelationId == other.CorrelationId &&
               CausationId == other.CausationId &&
               TenantId == other.TenantId &&
               CompanyId == other.CompanyId &&
               FencingToken == other.FencingToken &&
               CreatedAt == other.CreatedAt &&
               ProcessedAt == other.ProcessedAt &&
               DeliverAt == other.DeliverAt &&
               Status == other.Status &&
               RetryCount == other.RetryCount &&
               Error == other.Error &&
               Payload.Span.SequenceEqual(other.Payload.Span) &&
               Headers.Span.SequenceEqual(other.Headers.Span);
    }

    /// <inheritdoc/>
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(Id);
        hash.Add(MessageType);
        hash.Add(CorrelationId);
        hash.Add(CausationId);
        hash.Add(TenantId);
        hash.Add(CompanyId);
        hash.Add(FencingToken);
        hash.Add(CreatedAt);
        hash.Add(ProcessedAt);
        hash.Add(DeliverAt);
        hash.Add(Status);
        hash.Add(RetryCount);
        hash.Add(Error);
        hash.Add(Payload.Length);
        hash.Add(Headers.Length);
        return hash.ToHashCode();
    }
}
