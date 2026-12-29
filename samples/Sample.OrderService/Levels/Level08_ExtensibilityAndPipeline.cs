// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Diagnostics;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.Pipeline;
using EricksonLopez.Outbox.Retry;
using EricksonLopez.Outbox.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Sample.OrderService.Domain.Aggregates.OrderAggregate;
using Sample.OrderService.Infrastructure;
using Sample.OrderService.Infrastructure.Customization;
using Sample.OrderService.Support;

namespace Sample.OrderService.Levels;

public sealed class Level08_ExtensibilityAndPipeline : ILevel
{
    public int LevelNumber => 8;
    public string Title => "Custom Extensibility, Middlewares, Broker Routing & Seam Replacement";

    public async Task RunAsync()
    {
        var customSerializer = new ShowcaseCustomSerializer();
        var resolver = new InMemoryMessageTypeResolver(
        [
            ("order.created.v1", typeof(OrderCreatedEvent)),
            ("order.confirmed.v1", typeof(OrderConfirmedEvent))
        ]);
        var allMappings = resolver.GetAllMappings();
        Type? resolvedType = resolver.Resolve("order.created.v1");
        string alias = resolver.GetAlias(typeof(OrderCreatedEvent));
        bool found = resolver.TryGetAlias(typeof(OrderConfirmedEvent), out var confirmedAlias);
        if (resolvedType != typeof(OrderCreatedEvent) || alias != "order.created.v1" || !found || confirmedAlias != "order.confirmed.v1" || allMappings.Count != 2)
        {
            throw new InvalidOperationException("InMemoryMessageTypeResolver check failed.");
        }

        // Custom Error Sanitizer
        IErrorSanitizer customSanitizer = new CustomErrorSanitizer();
        string redacted = customSanitizer.Sanitize(new InvalidOperationException("Server=pg;Password=demo_secret"));
        string redactedText = customSanitizer.Sanitize("{\"password\":\"demo_secret\"}");
        if (!redacted.Contains("redacted", StringComparison.OrdinalIgnoreCase) ||
            redactedText.Contains("demo_secret", StringComparison.Ordinal))
        {
            throw new InvalidOperationException("CustomErrorSanitizer check failed.");
        }

        // Custom Retry Policies (IRetryPolicy & abstract RetryPolicy record)
        IRetryPolicy customRetryPolicy = new ShowcaseRetryPolicy(maxAttempts: 3);
        TimeSpan retryDelay1 = customRetryPolicy.GetNextDelay(1);
        TimeSpan retryDelay2 = customRetryPolicy.GetNextDelay(2);
        if (retryDelay1 <= TimeSpan.Zero ||
            retryDelay2 <= retryDelay1 ||
            retryDelay2 > TimeSpan.FromMilliseconds(250) ||
            !customRetryPolicy.ShouldRetry(1, new TimeoutException("Transient timeout")) ||
            customRetryPolicy.ShouldRetry(1, new ArgumentException("Permanent validation failure")) ||
            customRetryPolicy.ShouldRetry(3, new TimeoutException("Attempt limit reached")))
        {
            throw new InvalidOperationException("ShowcaseRetryPolicy check failed.");
        }

        RetryPolicy linearRetryPolicy = new ShowcaseLinearRetryPolicy(TimeSpan.FromMilliseconds(25), MaxAttempts: 3);
        TimeSpan? linearDelay1 = linearRetryPolicy.GetNextDelay(1);
        TimeSpan? linearDelay2 = linearRetryPolicy.GetNextDelay(2);
        TimeSpan? linearDelay3 = linearRetryPolicy.GetNextDelay(3);
        if (linearDelay1 is null || linearDelay1.Value <= TimeSpan.Zero ||
            linearDelay2 is null || linearDelay2.Value <= linearDelay1.Value ||
            linearDelay2.Value > TimeSpan.FromMilliseconds(50) ||
            linearDelay3 is not null)
        {
            throw new InvalidOperationException("ShowcaseLinearRetryPolicy check failed.");
        }

        // Custom Middlewares & OutboxPipeline
        var services = new ServiceCollection();
        services.AddLogging(b => b.SetMinimumLevel(LogLevel.Warning));
        services.AddOutbox(options =>
        {
            options.UseSerializer<ShowcaseCustomSerializer>();
            options.UseTypeResolver(resolver);
            options.UseBroker<ConsoleBrokerPublisher>();
            options.UseBroker(
                static sp => new ConsoleBrokerPublisher(sp.GetRequiredService<ILogger<ConsoleBrokerPublisher>>()),
                RetryPolicy.Default,
                new CircuitBreakerState(5, TimeSpan.FromSeconds(30)));
            options.UseBroker(
                new ConsoleBrokerPublisher(NullLogger<ConsoleBrokerPublisher>.Instance),
                linearRetryPolicy);
            options.Route("order.created.v1").ToPublisher(new TypedBrokerPublisher(NullLogger<TypedBrokerPublisher>.Instance));
            options.Route("order.routed.factory.v1").ToPublisher(sp => new ConsoleBrokerPublisher(sp.GetRequiredService<ILogger<ConsoleBrokerPublisher>>()));
            options.RouteGroup("order.confirmed.v1", "batch.test.v1")
                .ToPublisher(sp => new ConsoleBrokerPublisher(sp.GetRequiredService<ILogger<ConsoleBrokerPublisher>>()));
            options.RouteGroup((IEnumerable<string>)["showcase.notification.v1"])
                .ToPublisher(new ConsoleBrokerPublisher(NullLogger<ConsoleBrokerPublisher>.Instance));
        });

        await using var provider = services.BuildServiceProvider();
        var selector = provider.GetRequiredService<IBrokerSelector>();

        var sampleMsg = new OutboxMessage(
            Guid.NewGuid(),
            "order.created.v1",
            customSerializer.Serialize(new OrderCreatedEvent(Guid.NewGuid(), "CUST-L8", 88m, DateTimeOffset.UtcNow)),
            "corr-l8",
            "cause-l8",
            "{}"u8.ToArray(),
            DateTimeOffset.UtcNow,
            null,
            null,
            OutboxMessageStatus.Pending,
            0,
            null);

        var selectedPublisher = selector.GetPublisher(sampleMsg);
        if (selectedPublisher is not TypedBrokerPublisher)
        {
            throw new InvalidOperationException("Expected IBrokerSelector to resolve TypedBrokerPublisher for order.created.v1.");
        }

        var middlewares = new IOutboxMiddleware[]
        {
            new TelemetryOutboxMiddleware(NullLogger<TelemetryOutboxMiddleware>.Instance),
            new MessageFilterMiddleware(NullLogger<MessageFilterMiddleware>.Instance),
            new HeaderEnrichmentMiddleware()
        };

        var pipeline = new OutboxPipeline(
            middlewares,
            (m, meta, ct) => selectedPublisher.PublishRawAsync(m, meta, new DispatchContext(ct, 1)));

        var result = await pipeline.ExecuteAsync(
            sampleMsg,
            new OutboxMessageMetadata("corr-l8", "cause-l8", "order.created.v1"),
            CancellationToken.None);
        result.ThrowIfInvalid();

        // Exercise ITypedBrokerPublisher directly
        var typedPublisher = (ITypedBrokerPublisher)selectedPublisher;
        var envelope = new MessageEnvelope<OrderCreatedEvent>(
            new OrderCreatedEvent(Guid.NewGuid(), "CUST-TYPED", 120m, DateTimeOffset.UtcNow),
            new OutboxMessageMetadata("corr-typed", null, "order.created.v1"));
        (await typedPublisher.PublishAsync(envelope, new DispatchContext(CancellationToken.None, 1))).ThrowIfInvalid();
        var batchRes = await typedPublisher.PublishBatchAsync([envelope], new DispatchContext(CancellationToken.None, 1));
        if (batchRes.Count != 1 || !batchRes[0].Success)
        {
            throw new InvalidOperationException("ITypedBrokerPublisher batch dispatch check failed.");
        }

        // Also exercise DefaultOutboxJsonSerializer
        var defaultJson = new DefaultOutboxJsonSerializer();
        var jsonBytes = defaultJson.Serialize(new SampleOrderDto(42));
        var decoded = defaultJson.Deserialize<SampleOrderDto>(jsonBytes.Span);
        if (decoded.Id != 42)
        {
            throw new InvalidOperationException("DefaultOutboxJsonSerializer check failed.");
        }

        Console.WriteLine("[Level 08] Verified custom serializer, resolver, middleware pipeline, and type-based broker routing.");
    }

    private sealed record SampleOrderDto(int Id);
}
