// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Aspire;
using EricksonLopez.Outbox.Diagnostics;
using EricksonLopez.Outbox.Generated;
using EricksonLopez.Outbox.OpenTelemetry;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Sample.OrderService.Infrastructure;

namespace Sample.OrderService.Levels;

public sealed class Level13_DiagnosticsAndOpenTelemetry : ILevel
{
    public int LevelNumber => 13;
    public string Title => "Diagnostics, W3C OpenTelemetry Tracing & .NET Aspire";

    public Task RunAsync()
    {
        // 1. OutboxW3CTracePropagator with an active ActivityListener
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == OutboxActivitySource.SourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded
        };
        ActivitySource.AddActivityListener(listener);

        var msgId = Guid.NewGuid();
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

        using (var storeActivity = OutboxActivitySource.StartStoreActivity("order.created.v1", msgId.ToString(), "corr-otel-1"))
        {
            storeActivity?.AddBaggage("tenant", "tenant-otel");
            OutboxW3CTracePropagator.InjectTraceHeaders(headers, storeActivity);
        }

        bool extracted = OutboxW3CTracePropagator.TryExtractTraceContext(headers, out var parentCtx, out var baggage);
        if (!extracted || parentCtx == default)
        {
            throw new InvalidOperationException("OutboxW3CTracePropagator failed to extract W3C trace context.");
        }

        using var dispatchActivity = OutboxActivitySource.StartDispatchActivity(
            "order.created.v1", "corr-otel-1", parentCtx.TraceId.ToString(), parentCtx.TraceState, msgId.ToString(), "kafka");
        using var consumerActivity = OutboxW3CTracePropagator.StartConsumerActivity(
            "order.created.v1", msgId.ToString(), headers, "corr-otel-1", "kafka");

        // 2. OutboxMetrics
        using var metrics = new OutboxMetrics();
        _ = metrics.CreateChannelFillGauge(() => 3, 100);
        metrics.RecordStoreDuration(0.004, "order.created.v1");
        metrics.RecordStoreDuration(0.002, "order.created.v1", includeMessageTypeTag: false);

        // 3. OutboxLogMessages (all 30+ structured [LoggerMessage] extensions)
        using var loggerFactory = LoggerFactory.Create(b => { });
        var logger = loggerFactory.CreateLogger("ShowcaseDiagnostics");
        var ex = new InvalidOperationException("Sample diagnostic error");

        logger.BatchFetched(10, 5);
        logger.ChannelCancelled();
        logger.DbRetryAttempt(ex, 1, 3);
        logger.DispatcherConsumerCrashed(ex, 1);
        logger.DispatcherConsumerStarted(1);
        logger.DispatcherConsumerStopped(1);
        logger.DispatcherStarting(2, 100, true);
        logger.DispatcherStopped();
        logger.DlqInsertFailed(ex, msgId, "order.created.v1");
        logger.DlqPayloadFallback(msgId, "order.created.v1", 5, "Fallback", "{}");
        logger.HeadersDeserializeFailed(ex, msgId);
        logger.HeadersTooLarge(msgId, 70_000);
        logger.InboxCleanupError(ex);
        logger.InboxCleanupPurged(DateTimeOffset.UtcNow);
        logger.InboxCleanupStarted(TimeSpan.FromDays(7), TimeSpan.FromHours(1));
        logger.InboxDuplicateDetected(msgId, "billing-worker");
        logger.InvalidDispatchResultDetected(msgId, "order.created.v1");
        logger.MessageDeadLettered(msgId, "order.created.v1", 5);
        logger.MessageDelayedNoRetry(msgId);
        logger.MessageDispatched(msgId, "order.created.v1", 8);
        logger.MessageDispatchFailed(ex, msgId, "order.created.v1");
        logger.MessageRetried(msgId, "order.created.v1", 1, 5);
        logger.PayloadTooLarge(msgId, 2_000_000);
        logger.PollerError(ex);
        logger.PollerStarted(100, 250, 2);
        logger.PollerStopped();
        logger.ProducerOnlyMode();
        logger.ReclaimedStaleMessages(2);
        logger.StartupValidationFailed(1, "Sample startup check");
        logger.StartupValidationPassed();
        logger.ThirdPartyDeadLetterRepositoryRegistered("CustomDlqRepo");

        // 4. .NET Aspire host builder integration (EricksonLopez.Outbox.Aspire)
        var hostBuilder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
        hostBuilder.AddOutbox(o =>
        {
            o.UseGeneratedTypes(OutboxJsonContext.Default);
            o.ConfigureRuntimeOptions(rt => rt.InstanceId = "aspire-showcase");
        });
        using var host = hostBuilder.Build();
        _ = OutboxEventIds.MessageDispatched;

        Console.WriteLine($"[Level 13] Verified W3C TraceContext (baggage={baggage.Count}), OutboxMetrics, LogMessages, and Aspire AddOutbox.");
        return Task.CompletedTask;
    }
}
