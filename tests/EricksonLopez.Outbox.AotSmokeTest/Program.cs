// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox;
using EricksonLopez.Outbox.Diagnostics;
using EricksonLopez.Outbox.Dispatcher;
using EricksonLopez.Outbox.Generated;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Retry;
using EricksonLopez.Outbox.Serialization;
using EricksonLopez.Outbox.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace EricksonLopez.Outbox.AotSmokeTest;

public static class Program
{
    public static async Task<int> Main(string[] args)
    {
        Console.WriteLine("[AOT Smoke Test] Initializing EricksonLopez.Outbox Native AOT verification...");

        try
        {
            // 1. Verify NativeAotJsonSerializer directly (both byte[] and IBufferWriter<byte> paths)
            var serializer = new NativeAotJsonSerializer(OutboxGeneratedJsonContext.Default);
            var originalMsg = new TestMessage { Id = Guid.NewGuid(), Payload = "aot-direct-serialize" };
            var utf8Bytes = serializer.Serialize(originalMsg);
            var bufferWriter = new ArrayBufferWriter<byte>(128);
            serializer.Serialize(originalMsg, bufferWriter);
            var roundTripped = serializer.Deserialize<TestMessage>(bufferWriter.WrittenSpan);

            if (utf8Bytes.IsEmpty || roundTripped.Id != originalMsg.Id || roundTripped.Payload != originalMsg.Payload)
            {
                Console.Error.WriteLine("[AOT Smoke Test] FAILED: NativeAotJsonSerializer round-trip mismatch.");
                return 1;
            }

            // 2. Verify CircuitBreakerState state machine transitions
            var circuitBreaker = new CircuitBreakerState(failureThreshold: 2, openDuration: TimeSpan.FromSeconds(30));
            if (!circuitBreaker.AllowRequest() || circuitBreaker.State != CircuitState.Closed)
            {
                Console.Error.WriteLine("[AOT Smoke Test] FAILED: CircuitBreakerState initial state invalid.");
                return 1;
            }

            circuitBreaker.RecordFailure();
            circuitBreaker.RecordFailure();
            if (circuitBreaker.State != CircuitState.Open || circuitBreaker.AllowRequest())
            {
                Console.Error.WriteLine("[AOT Smoke Test] FAILED: CircuitBreakerState did not transition to Open.");
                return 1;
            }

            circuitBreaker.RecordSuccess();
            if (circuitBreaker.State != CircuitState.Closed)
            {
                Console.Error.WriteLine("[AOT Smoke Test] FAILED: CircuitBreakerState did not close after RecordSuccess.");
                return 1;
            }

            // 3. Verify DefaultErrorSanitizer source-generated regex redaction under NativeAOT
            var sanitizer = new DefaultErrorSanitizer();
            var sanitized = sanitizer.Sanitize(new InvalidOperationException("Host=pg.internal;Password=TopSecret123;Username=app"));
            if (sanitized.Contains("TopSecret123", StringComparison.Ordinal) ||
                !sanitized.Contains("***REDACTED***", StringComparison.Ordinal))
            {
                Console.Error.WriteLine("[AOT Smoke Test] FAILED: DefaultErrorSanitizer failed to redact credentials.");
                return 1;
            }

            // 4. Configure full DI container with DefaultOutbox, OutboxMessageBuilder<T>, and OutboxChannel / Dispatcher
            var fakeRepository = new FakeOutboxRepository();
            var fakeDlq = new FakeDeadLetterRepository();
            var fakeBroker = new FakeBrokerPublisher();

            var services = new ServiceCollection();
            services.AddLogging();
            services.AddSingleton<IOutboxRepository>(fakeRepository);
            services.AddSingleton<IDeadLetterRepository>(fakeDlq);
            services.AddSingleton<IBrokerPublisher>(fakeBroker);

            services.AddOutbox(options =>
            {
                options.UseGeneratedTypes(OutboxGeneratedJsonContext.Default);
            });

            services.AddOutboxDispatcher(options =>
            {
                options.BatchSize = 10;
                options.PollingInterval = TimeSpan.FromMilliseconds(25);
                options.UseAdaptivePolling = true;
                options.MaxDegreeOfParallelism = 1;
            });

            services.AddInMemoryInbox();

            await using var provider = services.BuildServiceProvider();

            var resolver = provider.GetRequiredService<IOutboxMessageTypeResolver>();
            if (resolver.Resolve("test.message.v1") != typeof(TestMessage))
            {
                Console.Error.WriteLine("[AOT Smoke Test] FAILED: GeneratedMessageTypeResolver did not resolve TestMessage.");
                return 1;
            }

            // 5. Exercise DefaultOutbox.StoreAsync and OutboxMessageBuilder<T> inside a DI scope
            await using (var scope = provider.CreateAsyncScope())
            {
                var outbox = scope.ServiceProvider.GetRequiredService<IOutbox>();
                var txContext = new OutboxTransactionContext(connection: new object(), transaction: new object());

                await outbox.StoreAsync(
                    new TestMessage { Id = Guid.NewGuid(), Payload = "direct-store-async" },
                    txContext);

                await outbox.Publish(new TestMessage { Id = Guid.NewGuid(), Payload = "fluent-builder-store" })
                    .WithTransaction(txContext)
                    .WithCorrelationId("corr-aot-001")
                    .WithCausationId("caus-aot-001")
                    .WithHeader("x-aot-smoke", "verified")
                    .StoreAsync();
            }

            // 6. Start hosted services (OutboxStartupValidator + OutboxDispatcherBackgroundService -> OutboxChannel + AdaptivePoller)
            var hostedServices = provider.GetServices<IHostedService>();
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

            foreach (var hostedService in hostedServices)
            {
                await hostedService.StartAsync(cts.Token);
            }

            provider.GetRequiredService<IPollerWakeup>().WakeUp();

            var sw = Stopwatch.StartNew();
            while (fakeBroker.CapturedMessages.Count < 2 && sw.Elapsed < TimeSpan.FromSeconds(5))
            {
                await Task.Delay(15, cts.Token);
            }

            foreach (var hostedService in hostedServices)
            {
                await hostedService.StopAsync(CancellationToken.None);
            }

            if (fakeBroker.CapturedMessages.Count != 2)
            {
                Console.Error.WriteLine($"[AOT Smoke Test] FAILED: Expected 2 dispatched messages via OutboxChannel, got {fakeBroker.CapturedMessages.Count}.");
                return 1;
            }

            // 7. Verify CloudEvents v1.0 Native AOT envelope serialization (ADR-063)
            var dispatched = fakeRepository.Inner.GetDispatched();
            var ceMsg = dispatched[0].CorrelationId == "corr-aot-001" ? dispatched[0] : dispatched[1];
            var ceBytes = ceMsg.ToCloudEventJsonBytes(source: "urn:aot-smoke:outbox");
            var ceRoundTrip = OutboxCloudEventExtensions.DeserializeCloudEventEnvelope(ceBytes);
            if (ceRoundTrip.SpecVersion != "1.0" ||
                ceRoundTrip.Type != "test.message.v1" ||
                ceRoundTrip.CorrelationId != "corr-aot-001" ||
                ceRoundTrip.CausationId != "caus-aot-001")
            {
                Console.Error.WriteLine("[AOT Smoke Test] FAILED: CloudEvents v1.0 envelope round-trip mismatch.");
                return 1;
            }

            // 8. Verify unified v4.0 two-phase EricksonLopez.Inbox execution under full trimming / AOT
            var inboxChecker = provider.GetRequiredService<IIdempotencyChecker>();
            int inboxExecutions = 0;
            bool firstRun = await inboxChecker.ExecuteIdempotentlyAsync("aot-msg-1", "aot-consumer", _ =>
            {
                inboxExecutions++;
                return ValueTask.CompletedTask;
            });
            bool secondRun = await inboxChecker.ExecuteIdempotentlyAsync("aot-msg-1", "aot-consumer", _ =>
            {
                inboxExecutions++;
                return ValueTask.CompletedTask;
            });

            if (!firstRun || secondRun || inboxExecutions != 1)
            {
                Console.Error.WriteLine("[AOT Smoke Test] FAILED: Two-phase Inbox deduplication mismatch.");
                return 1;
            }

            Console.WriteLine("[AOT Smoke Test] SUCCESS: EricksonLopez.Outbox & EricksonLopez.Inbox v4.0.0 Native AOT end-to-end smoke test passed.");
            return 0;
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"[AOT Smoke Test] EXCEPTION: {ex.Message}");
            Console.Error.WriteLine(ex.StackTrace);
            return 1;
        }
    }
}
