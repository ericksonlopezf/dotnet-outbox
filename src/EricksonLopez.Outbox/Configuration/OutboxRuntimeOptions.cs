// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Outbox;

/// <summary>
/// Represents the runtime configuration options governing message processing in the outbox.
/// </summary>
public sealed class OutboxRuntimeOptions
{
    /// <summary>
    /// Gets or sets the unique identifier for this specific instance of the outbox runtime.
    /// </summary>
    /// <value>
    /// The runtime instance identifier string. The default value is a newly generated 32-character hexadecimal GUID (<c>Guid.NewGuid().ToString("N")</c>).
    /// </value>
    public string InstanceId { get; set; } = Guid.NewGuid().ToString("N");

    /// <summary>
    /// Gets or sets the database schema name where the outbox tables reside.
    /// </summary>
    /// <value>
    /// A non-empty identifier containing only alphanumeric characters, underscores, and hyphens. The default value is <c>outbox</c>.
    /// </value>
    public string SchemaName { get; set; } = "outbox";

    /// <summary>
    /// Gets or sets the base name of the outbox messages table.
    /// </summary>
    /// <value>
    /// A non-empty identifier containing only alphanumeric characters, underscores, and hyphens. The default value is <c>messages</c>.
    /// </value>
    public string TableName { get; set; } = "messages";

    /// <summary>
    /// Gets or sets the maximum allowed size, in bytes, for an individual message payload.
    /// </summary>
    /// <value>
    /// The payload limit in bytes. The default value is <c>1048576</c> (1 MiB).
    /// </value>
    public int MaxPayloadSizeInBytes { get; set; } = 1024 * 1024;

    /// <summary>
    /// Gets or sets the maximum allowed size, in bytes, for the serialized metadata headers of a message.
    /// </summary>
    /// <value>
    /// The header limit in bytes. The default value is <c>65536</c> (64 KiB).
    /// </value>
    public int MaxHeaderSizeInBytes { get; set; } = 64 * 1024;

    /// <summary>
    /// Gets or sets a value indicating whether to throw an exception if an unregistered message type is encountered.
    /// </summary>
    /// <value>
    /// <see langword="true"/> to throw <see cref="OutboxTypeNotRegisteredException"/> for unregistered types; otherwise, <see langword="false"/>. The default value is <see langword="true"/>.
    /// </value>
    public bool ThrowOnUnregisteredType { get; set; } = true;

    /// <summary>
    /// Gets or sets the maximum age of a message before it is eligible for cleanup or archival.
    /// </summary>
    /// <value>
    /// A <see cref="TimeSpan"/> specifying the maximum retention age. The default value is <c>30</c> days (<c>TimeSpan.FromDays(30)</c>).
    /// </value>
    public TimeSpan MaxMessageAge { get; set; } = TimeSpan.FromDays(30);

    /// <summary>
    /// Gets or sets the maximum exponential backoff delay, in seconds, for failed messages awaiting retry.
    /// </summary>
    /// <value>
    /// The maximum backoff cap in seconds. The default value is <c>3600</c> (1 hour).
    /// </value>
    public int MaxBackoffSeconds { get; set; } = 3600;

    /// <summary>
    /// Gets or sets the threshold (number of estimated rows) above which exact <c>COUNT(*)</c> is bypassed in favor of catalog estimates.
    /// </summary>
    /// <value>
    /// The row count threshold. The default value is <c>50000</c>.
    /// </value>
    public int LargeTableThreshold { get; set; } = 50_000;

    /// <summary>
    /// Gets or sets a value indicating whether dispatched messages are physically deleted from the outbox table.
    /// </summary>
    /// <value>
    /// <see langword="true"/> to delete messages on dispatch; <see langword="false"/> to mark them as <see cref="OutboxMessageStatus.Dispatched"/>. The default value is <see langword="true"/>.
    /// </value>
    public bool DeleteOnDispatch { get; set; } = true;

    /// <summary>
    /// Gets or sets the maximum number of messages that can be stored per second via <see cref="IOutbox.StoreAsync{TMessage}(TMessage, Persistence.IOutboxTransactionContext, System.Threading.CancellationToken)"/>.
    /// </summary>
    /// <value>
    /// The rate limit in messages per second, or <c>0</c> for no limit (unbounded). The default value is <c>0</c>.
    /// </value>
    public int MaxStoreRatePerSecond { get; set; }

    /// <summary>
    /// Gets or sets the maximum number of retry and lease-reclamation attempts before a message
    /// is permanently dead-lettered to prevent infinite crash loops.
    /// </summary>
    /// <value>
    /// The maximum retry count. The default value is <c>10</c>.
    /// </value>
    public int MaxRetryCount { get; set; } = 10;

    /// <summary>
    /// Gets or sets the maximum number of stale messages (<see cref="OutboxMessageStatus.InFlight"/>) reclaimed per reclaim cycle.
    /// </summary>
    /// <value>
    /// The batch limit in messages. The default value is <c>1000</c>.
    /// </value>
    public int ReclaimBatchLimit { get; set; } = 1000;

    /// <summary>
    /// Gets or sets a value indicating whether to include the <c>messaging.message.type</c> tag
    /// on OpenTelemetry metrics instruments (counters and histograms).
    /// </summary>
    /// <value>
    /// <see langword="true"/> to include the message type tag; otherwise, <see langword="false"/>. The default value is <see langword="true"/>.
    /// </value>
    public bool IncludeMessageTypeTag { get; set; } = true;
}
