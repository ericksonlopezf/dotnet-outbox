// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Outbox;

/// <summary>
/// Represents the configuration options for the Outbox Dispatcher background service.
/// </summary>
public sealed class OutboxDispatcherOptions
{
    /// <summary>
    /// Gets or sets a value indicating whether all registered pipeline middlewares are registered as singletons.
    /// </summary>
    /// <value>
    /// <see langword="true"/> to cache the built middleware pipeline across batches and avoid per-batch allocations;
    /// otherwise, <see langword="false"/>. The default value is <see langword="false"/>.
    /// </value>
    public bool HasOnlySingletonMiddlewares { get; set; }

    /// <summary>
    /// Gets or sets the fixed time interval to wait between polling cycles when the outbox is empty.
    /// </summary>
    /// <value>
    /// A <see cref="TimeSpan"/> strictly greater than <see cref="TimeSpan.Zero"/>. The default value is <c>500</c> milliseconds (<c>TimeSpan.FromMilliseconds(500)</c>).
    /// </value>
    public TimeSpan PollingInterval { get; set; } = TimeSpan.FromMilliseconds(500);

    /// <summary>
    /// Gets or sets a value indicating whether the dispatcher should dynamically adjust the polling interval based on load.
    /// </summary>
    /// <value>
    /// <see langword="true"/> to enable adaptive polling; otherwise, <see langword="false"/>. The default value is <see langword="true"/>.
    /// </value>
    public bool UseAdaptivePolling { get; set; } = true;

    /// <summary>
    /// Gets or sets the maximum number of messages retrieved from the database per polling cycle.
    /// </summary>
    /// <value>
    /// A positive integer (<c>&gt; 0</c>) specifying the batch size in messages. The default value is <c>100</c>.
    /// </value>
    public int BatchSize { get; set; } = 100;

    /// <summary>
    /// Gets or sets the maximum number of concurrent consumer tasks draining the dispatcher channel.
    /// </summary>
    /// <value>
    /// A positive integer (<c>&gt; 0</c>) specifying the worker concurrency level. The default value is <c>min(Environment.ProcessorCount, 8)</c>.
    /// </value>
    /// <remarks>
    /// <para>
    /// Configures the number of parallel consumer worker tasks spawned by the dispatcher.
    /// </para>
    /// <para>
    /// Ordering Guarantee: Strict global FIFO publishing order across all messages is only guaranteed
    /// when <see cref="MaxDegreeOfParallelism"/> is set to <c>1</c> and in the absence of transient retries.
    /// When parallelism is greater than <c>1</c>, concurrent dispatch workers may interleave message deliveries
    /// to the underlying broker. For aggregate-level causal ordering, ensure consumer-side partition key routing.
    /// </para>
    /// </remarks>
    public int MaxDegreeOfParallelism { get; set; } = ComputeDefaultMaxDegreeOfParallelism(Environment.ProcessorCount);

    internal static int ComputeDefaultMaxDegreeOfParallelism(int processorCount) => Math.Min(processorCount, 8);

    /// <summary>
    /// Gets or sets the maximum number of batches to process per second when adaptive polling is draining a large backlog.
    /// </summary>
    /// <value>
    /// The rate limit in batches per second, or <c>0</c> for no limit (unbounded). The default value is <c>0</c>.
    /// </value>
    public int MaxBatchesPerSecond { get; set; }

    /// <summary>
    /// Gets or sets the maximum capacity of the in-memory channel connecting the poller to consumers.
    /// </summary>
    /// <value>
    /// A positive integer (<c>&gt; 0</c>) specifying the bounded channel capacity in messages. The default value is <c>1000</c>.
    /// </value>
    public int ChannelCapacity { get; set; } = 1000;

    /// <summary>
    /// Gets or sets the maximum number of retry attempts for a failed message dispatch before marking it as permanently failed.
    /// </summary>
    /// <value>
    /// A non-negative integer (<c>&gt;= 0</c>) specifying the retry limit. The default value is <c>10</c>.
    /// </value>
    public int MaxRetryCount { get; set; } = 10;

    /// <summary>
    /// Gets or sets the timeout duration after which a stuck message is considered stale and available for reclamation.
    /// </summary>
    /// <value>
    /// A <see cref="TimeSpan"/> specifying the stale lease timeout (recommended at least <c>30</c> seconds). The default value is <c>5</c> minutes (<c>TimeSpan.FromMinutes(5)</c>).
    /// </value>
    public TimeSpan ReclaimTimeout { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Gets or sets the interval between background checks for stale messages to reclaim.
    /// </summary>
    /// <value>
    /// A <see cref="TimeSpan"/> strictly greater than <see cref="TimeSpan.Zero"/>. The default value is <c>1</c> minute (<c>TimeSpan.FromMinutes(1)</c>).
    /// </value>
    public TimeSpan ReclaimInterval { get; set; } = TimeSpan.FromMinutes(1);

    /// <summary>
    /// Gets or sets the maximum number of retry attempts for a transient database operation failure before the exception propagates.
    /// </summary>
    /// <value>
    /// A non-negative integer (<c>&gt;= 0</c>) specifying the database retry count. The default value is <c>3</c>.
    /// </value>
    public int DbRetryMaxAttempts { get; set; } = 3;

    /// <summary>
    /// Gets or sets the base delay in milliseconds between database operation retry attempts.
    /// </summary>
    /// <value>
    /// A non-negative integer (<c>&gt;= 0</c>) specifying the base delay in milliseconds. The default value is <c>50</c>.
    /// </value>
    public int DbRetryBaseDelayMs { get; set; } = 50;

    /// <summary>
    /// Gets or sets the interval at which the approximate pending message count is refreshed and emitted as the <c>messaging.outbox.pending.messages</c> OpenTelemetry gauge.
    /// </summary>
    /// <value>
    /// A <see cref="TimeSpan"/> strictly greater than <see cref="TimeSpan.Zero"/> (recommended range: <c>5</c> to <c>60</c> seconds). The default value is <c>30</c> seconds (<c>TimeSpan.FromSeconds(30)</c>).
    /// </value>
    public TimeSpan PendingCountRefreshInterval { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets or sets a value indicating whether the dispatcher channel automatically renews active in-flight message leases
    /// in the background while a batch is being processed.
    /// </summary>
    /// <value>
    /// <see langword="true"/> to enable automatic background lease renewal; otherwise, <see langword="false"/>. The default value is <see langword="true"/>.
    /// </value>
    public bool EnableAutoLeaseRenewal { get; set; } = true;

    /// <summary>
    /// Gets or sets the optional interval between background lease renewal heartbeats for active in-flight messages.
    /// </summary>
    /// <value>
    /// A <see cref="TimeSpan"/> strictly greater than <see cref="TimeSpan.Zero"/> when specified, or <see langword="null"/> to default to one-third of <see cref="ReclaimTimeout"/>. The default value is <see langword="null"/>.
    /// </value>
    public TimeSpan? LeaseRenewalInterval { get; set; }
}
