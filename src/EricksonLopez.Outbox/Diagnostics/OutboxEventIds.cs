// Copyright © Erickson Lopez. MIT License.
using Microsoft.Extensions.Logging;

namespace EricksonLopez.Outbox.Diagnostics;

/// <summary>
/// Provides centralized <see cref="EventId"/> constants for all <c>EricksonLopez.Outbox</c> log messages.
/// </summary>
/// <remarks>
/// <list type="bullet">
/// <item><description>Range <c>10000-10099</c>: Dispatcher and channel events.</description></item>
/// <item><description>Range <c>10100-10199</c>: Startup and configuration events.</description></item>
/// <item><description>Range <c>10200-10299</c>: Poller events.</description></item>
/// <item><description>Range <c>10300-10399</c>: Idempotency and inbox events.</description></item>
/// </list>
/// </remarks>
public static class OutboxEventIds
{
    // Dispatcher events (10000-10099)
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.MessageDispatched"/>.</summary>
    public static readonly EventId MessageDispatched = new(10000, "MessageDispatched");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.MessageDispatchFailed"/>.</summary>
    public static readonly EventId MessageDispatchFailed = new(10001, "MessageDispatchFailed");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.MessageDeadLettered"/>.</summary>
    public static readonly EventId MessageDeadLettered = new(10002, "MessageDeadLettered");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.DlqInsertFailed"/>.</summary>
    public static readonly EventId DlqInsertFailed = new(10003, "DlqInsertFailed");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.MessageRetried"/>.</summary>
    public static readonly EventId MessageRetried = new(10004, "MessageRetried");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.ChannelCancelled"/>.</summary>
    public static readonly EventId ChannelCancelled = new(10005, "ChannelCancelled");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.PayloadTooLarge"/>.</summary>
    public static readonly EventId PayloadTooLarge = new(10006, "PayloadTooLarge");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.HeadersTooLarge"/>.</summary>
    public static readonly EventId HeadersTooLarge = new(10007, "HeadersTooLarge");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.HeadersDeserializeFailed"/>.</summary>
    public static readonly EventId HeadersDeserializeFailed = new(10008, "HeadersDeserializeFailed");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.MessageDelayedNoRetry"/>.</summary>
    public static readonly EventId MessageDelayedNoRetry = new(10009, "MessageDelayedNoRetry");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.DbRetryAttempt"/>.</summary>
    public static readonly EventId DbRetryAttempt = new(10010, "DbRetryAttempt");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.InvalidDispatchResultDetected"/>.</summary>
    public static readonly EventId InvalidDispatchResultDetected = new(10011, "InvalidDispatchResultDetected");
    /// <summary>
    /// Specifies the event identifier for <see cref="OutboxLogMessages.DlqPayloadFallback"/>,
    /// emitted when a DLQ insert fails and the message payload is written to the structured log
    /// as a fallback recovery record.
    /// </summary>
    public static readonly EventId DlqPayloadFallback = new(10012, "DlqPayloadFallback");

    // Startup / configuration events (10100-10199)
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.StartupValidationFailed"/>.</summary>
    public static readonly EventId StartupValidationFailed = new(10100, "StartupValidationFailed");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.StartupValidationPassed"/>.</summary>
    public static readonly EventId StartupValidationPassed = new(10101, "StartupValidationPassed");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.ProducerOnlyMode"/>.</summary>
    public static readonly EventId ProducerOnlyMode = new(10102, "ProducerOnlyMode");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.DispatcherStarting"/>.</summary>
    public static readonly EventId DispatcherStarting = new(10103, "DispatcherStarting");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.DispatcherStopped"/>.</summary>
    public static readonly EventId DispatcherStopped = new(10104, "DispatcherStopped");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.DispatcherConsumerCrashed"/>.</summary>
    public static readonly EventId DispatcherConsumerCrashed = new(10105, "DispatcherConsumerCrashed");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.DispatcherConsumerStarted"/>.</summary>
    public static readonly EventId DispatcherConsumerStarted = new(10106, "DispatcherConsumerStarted");
    /// <summary>Specifies the event identifier for <c>CircuitBreakerTripped</c>.</summary>
    public static readonly EventId CircuitBreakerTripped = new(10107, "CircuitBreakerTripped");
    /// <summary>Specifies the event identifier for <c>CircuitBreakerReset</c>.</summary>
    public static readonly EventId CircuitBreakerReset = new(10108, "CircuitBreakerReset");
    /// <summary>Specifies the event identifier for <c>CircuitBreakerHalfOpen</c>.</summary>
    public static readonly EventId CircuitBreakerHalfOpen = new(10109, "CircuitBreakerHalfOpen");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.ThirdPartyDeadLetterRepositoryRegistered"/>.</summary>
    public static readonly EventId ThirdPartyDeadLetterRepositoryRegistered = new(10112, "ThirdPartyDeadLetterRepositoryRegistered");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.DispatcherConsumerStopped"/>.</summary>
    public static readonly EventId DispatcherConsumerStopped = new(10113, "DispatcherConsumerStopped");

    // Poller events (10200-10299)
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.PollerStarted"/>.</summary>
    public static readonly EventId PollerStarted = new(10200, "PollerStarted");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.PollerStopped"/>.</summary>
    public static readonly EventId PollerStopped = new(10201, "PollerStopped");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.PollerError"/>.</summary>
    public static readonly EventId PollerError = new(10202, "PollerError");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.BatchFetched"/>.</summary>
    public static readonly EventId BatchFetched = new(10203, "BatchFetched");

    // Idempotency / inbox events (10300-10399)
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.InboxCleanupStarted"/>.</summary>
    public static readonly EventId InboxCleanupStarted = new(10300, "InboxCleanupStarted");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.InboxCleanupPurged"/>.</summary>
    public static readonly EventId InboxCleanupPurged = new(10301, "InboxCleanupPurged");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.InboxCleanupError"/>.</summary>
    public static readonly EventId InboxCleanupError = new(10302, "InboxCleanupError");
    /// <summary>Specifies the event identifier for <see cref="OutboxLogMessages.InboxDuplicateDetected"/>.</summary>
    public static readonly EventId InboxDuplicateDetected = new(10303, "InboxDuplicateDetected");
}
