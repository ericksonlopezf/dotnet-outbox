// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Diagnostics;
using EricksonLopez.Outbox.Retry;
using EricksonLopez.Outbox.Testing;
using Microsoft.Extensions.Logging;

namespace Sample.OrderService.Levels;

public sealed class Level06_ErrorHandlingAndRecovery : ILevel
{
    public int LevelNumber => 6;
    public string Title => "Fault Models, Retry Policies, Circuit Breaker & Error Sanitization";

    public async Task RunAsync()
    {
        // 1. DispatchResult factory methods + ThrowIfInvalid()
        var ok = DispatchResult.Ok();
        ok.ThrowIfInvalid();
        var retry1 = DispatchResult.FailAndRetry(new TimeoutException("Broker timeout"));
        var retry2 = DispatchResult.FailAndRetry(new TimeoutException("Rate limited"), incrementRetryCount: false);
        var fatalEx = DispatchResult.FailFatal(new InvalidOperationException("Corrupt payload"));
        var fatalStr = DispatchResult.FailFatal("Schema violation");
        var fatalMsg = DispatchResult.FailFatal(Guid.NewGuid(), 3, "Max retries exceeded");

        if (!ok.Success || !retry1.ShouldRetry || retry2.IncrementRetryCount || fatalEx.ShouldRetry || fatalStr.ShouldRetry || fatalMsg.ShouldRetry)
        {
            throw new InvalidOperationException("Unexpected DispatchResult state.");
        }

        // 2. RetryPolicy hierarchy & IRetryPolicy
        _ = RetryPolicy.Default.GetNextDelay(1);
        _ = new FixedDelayRetryPolicy(TimeSpan.FromMilliseconds(50), 3).GetNextDelay(1);
        _ = new ExponentialBackoffRetryPolicy(TimeSpan.FromMilliseconds(50), 4, 2.0, TimeSpan.FromSeconds(5)).GetNextDelay(2);
        _ = new JitterRetryPolicy(TimeSpan.FromMilliseconds(50), 4, 2.0, TimeSpan.FromSeconds(5), 0.2).GetNextDelay(2);

        IRetryPolicy ifaceRetry = new ExponentialBackoffPolicy(maxAttempts: 3, initialDelayMs: 10);
        _ = ifaceRetry.GetNextDelay(1);
        bool canRetry = ifaceRetry.ShouldRetry(1, new TimeoutException("Transient"));

        // 3. CircuitBreakerState transitions
        var cb = new CircuitBreakerState(failureThreshold: 2, openDuration: TimeSpan.FromMilliseconds(50), timeProvider: TimeProvider.System);
        cb.RecordFailure();
        cb.RecordFailure();
        bool blockedWhenOpen = !cb.AllowRequest();
        await Task.Delay(75);
        _ = cb.AllowRequest(); // HalfOpen
        cb.RecordSuccess();    // Closed
        if (!blockedWhenOpen || cb.State != CircuitState.Closed || !canRetry)
        {
            throw new InvalidOperationException("CircuitBreakerState or IRetryPolicy transition verification failed.");
        }

        // 4. RetryDispatcherInterceptor with FakeBrokerPublisher
        using var loggerFactory = LoggerFactory.Create(b => { });
        var fakeBroker = new FakeBrokerPublisher().WithSuccess();
        var interceptor = new RetryDispatcherInterceptor(
            fakeBroker,
            new FixedDelayRetryPolicy(TimeSpan.FromMilliseconds(1), 2),
            new CircuitBreakerState(5, TimeSpan.FromSeconds(10)),
            loggerFactory.CreateLogger<RetryDispatcherInterceptor>(),
            TimeProvider.System);
        var msg = new OutboxMessage(Guid.NewGuid(), "order.created.v1", "{}"u8.ToArray(), "c1", "c2", "{}"u8.ToArray(), DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null);
        var interceptorResult = await interceptor.PublishRawAsync(msg, new OutboxMessageMetadata("c1", "c2", "order.created.v1"), new DispatchContext(CancellationToken.None, 1));
        interceptorResult.ThrowIfInvalid();

        // 5. DefaultErrorSanitizer (both Exception and string overloads)
        var sanitizer = new DefaultErrorSanitizer();
        string redactedEx = sanitizer.Sanitize(new InvalidOperationException("Host=db;Password=super-secret-value;User=app"));
        string redactedJson = sanitizer.Sanitize("{\"apiKey\":\"sk_live_demo_redacted\",\"orderId\":42}");
        if (redactedEx.Contains("super-secret-value", StringComparison.Ordinal) ||
            redactedJson.Contains("sk_live_demo_redacted", StringComparison.Ordinal))
        {
            throw new InvalidOperationException("DefaultErrorSanitizer failed to redact sensitive data.");
        }

        // 6. Exception domain hierarchy
        _ = new OutboxException("base");
        _ = new OutboxConfigurationException("bad config");
        _ = new OutboxDispatchException(msg.Id, 2, "dispatch failed");
        _ = new OutboxHeadersTooLargeException(70_000, 65_536);
        _ = new OutboxPayloadTooLargeException(2_000_000, 1_048_576);
        _ = new OutboxRuntimeException("runtime");
        _ = new OutboxSerializationException("order.created.v1", new InvalidOperationException("json"));
        _ = new OutboxTypeNotRegisteredException(typeof(Level06_ErrorHandlingAndRecovery));
        _ = new CircuitBreakerOpenException("open");

        Console.WriteLine($"[Level 06] Verified DispatchResult, Retry policies, CircuitBreaker={cb.State}, and DefaultErrorSanitizer.");
    }
}
