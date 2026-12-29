// Copyright © Erickson Lopez. MIT License.
using System;
using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace EricksonLopez.Outbox.Diagnostics;

/// <summary>
/// Provides strongly typed OpenTelemetry meters and instruments for the Outbox pattern.
/// </summary>
/// <remarks>
/// <para>
/// All instruments follow OpenTelemetry semantic conventions for messaging.
/// </para>
/// <para>
/// Meter Lifecycle: <see cref="Meter"/> is created from the injected <see cref="IMeterFactory"/> when available,
/// or falls back to a standalone <see cref="System.Diagnostics.Metrics.Meter"/> instance disposed when <see cref="Dispose"/> is called.
/// </para>
/// <para>
/// Test isolation: when testing metric emissions, use <see cref="MeterListener"/> or a scoped
/// <c>IMeterFactory</c> / <c>InMemoryExporter</c> per test.
/// </para>
/// <para>
/// Cardinality warning for the <c>message_type</c> tag: several histograms and counters emit a <c>message_type</c> tag
/// (the alias from <c>[OutboxMessage("your.alias")]</c>), creating a distinct time series per unique alias.
/// To control cardinality:
/// </para>
/// <list type="bullet">
///   <item><description>Use short, stable aliases (for example, <c>"order.created.v1"</c>) instead of unbounded dynamic names.</description></item>
///   <item><description>Set <see cref="OutboxRuntimeOptions.IncludeMessageTypeTag"/> to <see langword="false"/> to omit the tag from metrics.</description></item>
///   <item><description>Configure collector or scraper relabeling rules if needed.</description></item>
/// </list>
/// </remarks>
public sealed class OutboxMetrics : IDisposable
{

    /// <summary>
    /// Gets the canonical name of the Outbox meter.
    /// </summary>
    public const string MeterName = "EricksonLopez.Outbox";

    /// <summary>
    /// Gets the semantic version reported by the Outbox meter.
    /// </summary>
    public const string MeterVersion = "5.0.0";

    /// <summary>
    /// Gets the meter instance used to create OpenTelemetry instruments.
    /// </summary>
    public Meter Meter { get; }

    /// <summary>
    /// Gets the counter tracking the total number of messages successfully dispatched to the broker.
    /// </summary>
    public Counter<long> MessagesDispatched { get; }

    /// <summary>
    /// Gets the counter tracking the total dispatch failures (transient + fatal combined).
    /// </summary>
    public Counter<long> DispatchFailures { get; }

    /// <summary>
    /// Gets the counter tracking the total number of messages moved to the dead-letter queue after exhausting all retry attempts.
    /// </summary>
    public Counter<long> DeadLettersTotal { get; }

    /// <summary>
    /// Gets the counter tracking the total number of retry attempts performed by the dispatcher.
    /// </summary>
    public Counter<long> RetryAttemptsTotal { get; }

    /// <summary>
    /// Gets the histogram tracking the time elapsed between message creation and its dispatch attempt (queue latency).
    /// </summary>
    public Histogram<double> QueueDuration { get; }

    /// <summary>
    /// Gets the histogram tracking the time taken by the broker publisher to send a single message over the network.
    /// </summary>
    public Histogram<double> DispatchDuration { get; }

    /// <summary>
    /// Gets the histogram tracking the time taken to build and store a message into the database.
    /// </summary>
    public Histogram<double> StoreDuration { get; }

    /// <summary>
    /// Gets the counter tracking the total number of messages reclaimed from the 'InFlight' state due to dispatcher crashes or timeouts.
    /// </summary>
    public Counter<long> ReclaimedMessages { get; }

    /// <summary>
    /// Gets the histogram tracking the number of messages fetched in a single database polling batch.
    /// </summary>
    public Histogram<int> BatchSize { get; }

    /// <summary>
    /// Gets the counter tracking the total number of DLQ INSERT failures.
    /// </summary>
    /// <remarks>
    /// A non-zero value means a message was dead-lettered in the outbox table (state=4) but
    /// the corresponding record could NOT be written to the dead-letter table (e.g., the DLQ
    /// table does not exist, or a constraint failed). The dead-letter data is lost from the
    /// DLQ, but the outbox message will not be re-processed. Monitor for spikes and set alerts.
    /// </remarks>
    public Counter<long> DlqInsertFailures { get; }

    /// <summary>
    /// Initializes a new instance of the <see cref="OutboxMetrics"/> class.
    /// </summary>
    /// <param name="meterFactory">An optional meter factory to resolve the meter instance.</param>
    public OutboxMetrics(IMeterFactory? meterFactory = null)
    {
        Meter = meterFactory?.Create(new MeterOptions(MeterName) { Version = MeterVersion })
                ?? new Meter(MeterName, MeterVersion);

        MessagesDispatched = Meter.CreateCounter<long>("messaging.outbox.messages.dispatched", "{message}", "Total messages successfully dispatched to the broker.");
        DispatchFailures = Meter.CreateCounter<long>("messaging.outbox.dispatch.errors", "{message}", "Total dispatch failures. Tag 'error.type' = 'transient' | 'fatal'.");
        DeadLettersTotal = Meter.CreateCounter<long>("messaging.outbox.messages.dead_lettered", "{message}", "Total messages moved to the dead-letter queue after exhausting retries.");
        RetryAttemptsTotal = Meter.CreateCounter<long>("messaging.outbox.retry.attempts", "{attempt}", "Total retry attempts performed by the dispatcher.");

        QueueDuration = Meter.CreateHistogram<double>("messaging.outbox.message.queue_duration", "s", "Time between message creation and dispatch attempt (queue latency). Note: Exemplars (like trace_id) are automatically attached by the OpenTelemetry .NET SDK when an Activity is present.");
        DispatchDuration = Meter.CreateHistogram<double>("messaging.outbox.publish.duration", "s", "Time taken by the broker publisher to send a single message. Note: Exemplars are automatically attached by the OpenTelemetry .NET SDK.");
        StoreDuration = Meter.CreateHistogram<double>("messaging.outbox.store.duration", "s", "Time taken to build and persist an outbox message to the database. Note: Exemplars are automatically attached by the OpenTelemetry .NET SDK.");
        ReclaimedMessages = Meter.CreateCounter<long>("messaging.outbox.messages.reclaimed", "{message}", "Total messages reclaimed from InFlight state due to dispatcher crash or timeout.");
        BatchSize = Meter.CreateHistogram<int>("messaging.outbox.poller.batch_size", "{message}", "Number of messages fetched in a single polling batch.");
        DlqInsertFailures = Meter.CreateCounter<long>("messaging.outbox.dlq.insert_failures", "{message}",
            "Total failures writing a dead-letter record to the DLQ table. " +
            "A non-zero value requires ops investigation — the message ID is in the 'outbox.dispatcher' log at level Error.");
    }

    /// <summary>
    /// Creates an observable gauge to monitor the fill ratio of the outbox dispatch channel.
    /// </summary>
    /// <param name="countProvider">A function that returns the current number of items in the channel.</param>
    /// <param name="capacity">The maximum capacity of the channel.</param>
    /// <returns>An observable gauge measuring the channel fill ratio.</returns>
    public ObservableGauge<double> CreateChannelFillGauge(Func<int> countProvider, int capacity)
    {
        return Meter.CreateObservableGauge<double>(
            "messaging.outbox.channel.fill_ratio",
            observeValue: () => capacity > 0 ? (double)countProvider() / capacity : 0.0,
            unit: "1",
            description: "Current fill ratio of the outbox dispatch channel [0.0=empty, 1.0=saturated]. " +
                         "Values approaching 1.0 indicate dispatcher backpressure is active.");
    }

    /// <summary>
    /// Records the time taken to store a message or batch in the database.
    /// </summary>
    /// <param name="seconds">The duration in seconds.</param>
    /// <param name="messageType">The message type alias or 'batch'.</param>
    public void RecordStoreDuration(double seconds, string messageType) =>
        RecordStoreDuration(seconds, messageType, includeMessageTypeTag: true);

    /// <summary>
    /// Records the time taken to store a message or batch in the database, optionally omitting the <c>message_type</c> tag for cardinality control.
    /// </summary>
    /// <param name="seconds">The duration in seconds.</param>
    /// <param name="messageType">The message type alias or 'batch'.</param>
    /// <param name="includeMessageTypeTag"><see langword="true"/> to attach the <c>message_type</c> tag; <see langword="false"/> to omit it.</param>
    public void RecordStoreDuration(double seconds, string messageType, bool includeMessageTypeTag)
    {
        var clampedSeconds = Math.Max(0.0, seconds);
        if (includeMessageTypeTag && !string.IsNullOrEmpty(messageType))
        {
            StoreDuration.Record(clampedSeconds, new TagList { { "message_type", messageType } });
        }
        else
        {
            StoreDuration.Record(clampedSeconds);
        }
    }

    /// <summary>
    /// Disposes the underlying meter instance and releases associated resources.
    /// </summary>
    public void Dispose()
    {
        Meter.Dispose();
    }
}



