// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.MassTransit;
using EricksonLopez.Outbox.Serialization;
using MassTransit;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Outbox.Tests.MassTransit;

public sealed class MassTransitBrokerPublisherTests
{
    public sealed record SampleTypedOrderEvent(int Id, string Status);

    private sealed class ThrowingFakePublishEndpoint : IPublishEndpoint
    {
        public ConnectHandle ConnectPublishObserver(IPublishObserver observer) => throw new NotImplementedException();
        public Task Publish<T>(T message, CancellationToken cancellationToken = default) where T : class => throw new InvalidOperationException("test");
        public Task Publish<T>(T message, IPipe<PublishContext<T>> publishPipe, CancellationToken cancellationToken = default) where T : class => throw new InvalidOperationException("test");
        public Task Publish<T>(T message, IPipe<PublishContext> publishPipe, CancellationToken cancellationToken = default) where T : class => throw new InvalidOperationException("test");
        public Task Publish(object message, CancellationToken cancellationToken = default) => throw new InvalidOperationException("test");
        public Task Publish(object message, Type messageType, CancellationToken cancellationToken = default) => throw new InvalidOperationException("test");
        public Task Publish(object message, IPipe<PublishContext> publishPipe, CancellationToken cancellationToken = default) => throw new InvalidOperationException("test");
        public Task Publish(object message, Type messageType, IPipe<PublishContext> publishPipe, CancellationToken cancellationToken = default) => throw new InvalidOperationException("test");
        public Task Publish<T>(object values, CancellationToken cancellationToken = default) where T : class => throw new InvalidOperationException("test");
        public Task Publish<T>(object values, IPipe<PublishContext<T>> publishPipe, CancellationToken cancellationToken = default) where T : class => throw new InvalidOperationException("test");
        public Task Publish<T>(object values, IPipe<PublishContext> publishPipe, CancellationToken cancellationToken = default) where T : class => throw new InvalidOperationException("test");
    }

    private sealed class CancelingFakePublishEndpoint(CancellationToken token) : IPublishEndpoint
    {
        public ConnectHandle ConnectPublishObserver(IPublishObserver observer) => throw new NotImplementedException();
        public Task Publish<T>(T message, CancellationToken cancellationToken = default) where T : class => Task.FromException(new OperationCanceledException(token));
        public Task Publish<T>(T message, IPipe<PublishContext<T>> publishPipe, CancellationToken cancellationToken = default) where T : class => Task.FromException(new OperationCanceledException(token));
        public Task Publish<T>(T message, IPipe<PublishContext> publishPipe, CancellationToken cancellationToken = default) where T : class => Task.FromException(new OperationCanceledException(token));
        public Task Publish(object message, CancellationToken cancellationToken = default) => Task.FromException(new OperationCanceledException(token));
        public Task Publish(object message, Type messageType, CancellationToken cancellationToken = default) => Task.FromException(new OperationCanceledException(token));
        public Task Publish(object message, IPipe<PublishContext> publishPipe, CancellationToken cancellationToken = default) => Task.FromException(new OperationCanceledException(token));
        public Task Publish(object message, Type messageType, IPipe<PublishContext> publishPipe, CancellationToken cancellationToken = default) => Task.FromException(new OperationCanceledException(token));
        public Task Publish<T>(object values, CancellationToken cancellationToken = default) where T : class => Task.FromException(new OperationCanceledException(token));
        public Task Publish<T>(object values, IPipe<PublishContext<T>> publishPipe, CancellationToken cancellationToken = default) where T : class => Task.FromException(new OperationCanceledException(token));
        public Task Publish<T>(object values, IPipe<PublishContext> publishPipe, CancellationToken cancellationToken = default) where T : class => Task.FromException(new OperationCanceledException(token));
    }

    private sealed class CapturingPublishEndpoint : IPublishEndpoint
    {
        public object? PublishedMessage { get; private set; }
        public Type? PublishedMessageType { get; private set; }
        public PublishContext? LastPublishContext { get; private set; }
        public SendHeaders LastHeaders { get; } = Substitute.For<SendHeaders>();

        public ConnectHandle ConnectPublishObserver(IPublishObserver observer) => throw new NotImplementedException();

        public Task Publish<T>(T message, CancellationToken cancellationToken = default) where T : class
        {
            PublishedMessage = message;
            PublishedMessageType = typeof(T);
            return Task.CompletedTask;
        }

        public Task Publish<T>(T message, IPipe<PublishContext<T>> publishPipe, CancellationToken cancellationToken = default) where T : class
        {
            PublishedMessage = message;
            PublishedMessageType = typeof(T);
            var ctx = Substitute.For<PublishContext<T>>();
            ctx.Headers.Returns(LastHeaders);
            LastPublishContext = ctx;
            publishPipe.Send(ctx).GetAwaiter().GetResult();
            return Task.CompletedTask;
        }

        public Task Publish<T>(T message, IPipe<PublishContext> publishPipe, CancellationToken cancellationToken = default) where T : class
        {
            PublishedMessage = message;
            PublishedMessageType = typeof(T);
            var ctx = Substitute.For<PublishContext>();
            ctx.Headers.Returns(LastHeaders);
            LastPublishContext = ctx;
            publishPipe.Send(ctx).GetAwaiter().GetResult();
            return Task.CompletedTask;
        }

        public Task Publish(object message, CancellationToken cancellationToken = default)
        {
            PublishedMessage = message;
            return Task.CompletedTask;
        }

        public Task Publish(object message, Type messageType, CancellationToken cancellationToken = default)
        {
            PublishedMessage = message;
            PublishedMessageType = messageType;
            return Task.CompletedTask;
        }

        public Task Publish(object message, IPipe<PublishContext> publishPipe, CancellationToken cancellationToken = default)
        {
            PublishedMessage = message;
            var ctx = Substitute.For<PublishContext>();
            ctx.Headers.Returns(LastHeaders);
            LastPublishContext = ctx;
            publishPipe.Send(ctx).GetAwaiter().GetResult();
            return Task.CompletedTask;
        }

        public Task Publish(object message, Type messageType, IPipe<PublishContext> publishPipe, CancellationToken cancellationToken = default)
        {
            PublishedMessage = message;
            PublishedMessageType = messageType;
            var ctx = Substitute.For<PublishContext>();
            ctx.Headers.Returns(LastHeaders);
            LastPublishContext = ctx;
            publishPipe.Send(ctx).GetAwaiter().GetResult();
            return Task.CompletedTask;
        }

        public Task Publish<T>(object values, CancellationToken cancellationToken = default) where T : class
        {
            PublishedMessage = values;
            return Task.CompletedTask;
        }

        public Task Publish<T>(object values, IPipe<PublishContext<T>> publishPipe, CancellationToken cancellationToken = default) where T : class
        {
            PublishedMessage = values;
            var ctx = Substitute.For<PublishContext<T>>();
            ctx.Headers.Returns(LastHeaders);
            LastPublishContext = ctx;
            publishPipe.Send(ctx).GetAwaiter().GetResult();
            return Task.CompletedTask;
        }

        public Task Publish<T>(object values, IPipe<PublishContext> publishPipe, CancellationToken cancellationToken = default) where T : class
        {
            PublishedMessage = values;
            var ctx = Substitute.For<PublishContext>();
            ctx.Headers.Returns(LastHeaders);
            LastPublishContext = ctx;
            publishPipe.Send(ctx).GetAwaiter().GetResult();
            return Task.CompletedTask;
        }
    }

    [Fact]
    public void BrokerSystemName_ReturnsMassTransit()
    {
        IBrokerPublisher publisher = new MassTransitBrokerPublisher(new CapturingPublishEndpoint());
        publisher.BrokerSystemName.Should().Be("masstransit");
    }

    [Fact]
    public async Task SingletonRegistrationWithScopedPublishEndpoint_UnderValidateScopes_SucceedsAndPublishes()
    {
        var endpoint = new CapturingPublishEndpoint();
        var services = new ServiceCollection();
        services.AddScoped<IPublishEndpoint>(_ => endpoint);
        services.AddOutboxMassTransitPublisher();

        await using var sp = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true
        });

        var publisher = sp.GetRequiredService<IBrokerPublisher>();
        publisher.BrokerSystemName.Should().Be("masstransit");

        var msgId = Guid.NewGuid();
        var msg = new OutboxMessage(
            msgId,
            "OrderCreated",
            Encoding.UTF8.GetBytes("{\"id\":42}"),
            null,
            null,
            Encoding.UTF8.GetBytes("{}"),
            DateTimeOffset.UtcNow,
            null,
            null,
            0,
            0,
            null)
        {
            TenantId = "tenant-99"
        };

        var result = await publisher.PublishRawAsync(msg, new OutboxMessageMetadata(null, null, null), new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        endpoint.LastPublishContext!.Received(1).MessageId = msgId;
        endpoint.LastHeaders.Received(1).Set("x-tenant-id", "tenant-99");
    }

    [Fact]
    public async Task PublishAsync_Should_Succeed()
    {
        var endpoint = new CapturingPublishEndpoint();
        var publisher = new MassTransitBrokerPublisher(endpoint);

        var corrId = Guid.NewGuid();
        var causeId = Guid.NewGuid();
        var msg = new MessageEnvelope<string>(
            "data",
            new OutboxMessageMetadata(corrId.ToString(), causeId.ToString(), null, "tenant-1", "company-1", new[] { new MetadataEntry("k", "v") }));

        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        endpoint.PublishedMessage.Should().Be("data");
        endpoint.LastPublishContext!.Received(1).CorrelationId = corrId;
        endpoint.LastPublishContext!.Received(1).InitiatorId = causeId;
        endpoint.LastHeaders.Received(1).Set("x-tenant-id", "tenant-1");
        endpoint.LastHeaders.Received(1).Set("x-company-id", "company-1");
        endpoint.LastHeaders.Received(1).Set("k", "v");
    }

    [Fact]
    public async Task PublishAsync_Should_Handle_Invalid_CorrelationId_Guid()
    {
        var endpoint = new CapturingPublishEndpoint();
        var publisher = new MassTransitBrokerPublisher(endpoint);

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata("not-a-guid", null, null, new[] { new MetadataEntry("k", "v") }));
        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        endpoint.LastPublishContext!.DidNotReceive().CorrelationId = Arg.Any<Guid?>();
        endpoint.LastHeaders.Received(1).Set("k", "v");
    }

    [Fact]
    public async Task PublishAsync_Should_Fail()
    {
        var endpoint = new ThrowingFakePublishEndpoint();
        var publisher = new MassTransitBrokerPublisher(endpoint);

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, null));
        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
    }

    [Fact]
    public async Task PublishBatchAsync_Should_Succeed()
    {
        var endpoint = new CapturingPublishEndpoint();
        var publisher = new MassTransitBrokerPublisher(endpoint);

        var msg1 = new MessageEnvelope<string>("data1", new OutboxMessageMetadata(null, null, null));
        var msg2 = new MessageEnvelope<string>("data2", new OutboxMessageMetadata(null, null, null));
        var result = await publisher.PublishBatchAsync([msg1, msg2], new DispatchContext(CancellationToken.None, 1));

        result.Count.Should().Be(2);
        result[0].Success.Should().BeTrue();
        result[1].Success.Should().BeTrue();
    }

    [Fact]
    public async Task PublishRawAsync_Should_Succeed_And_Propagate_MessageId()
    {
        var endpoint = new CapturingPublishEndpoint();
        var publisher = new MassTransitBrokerPublisher(endpoint);

        var msgId = Guid.NewGuid();
        var corrId = Guid.NewGuid();
        var msg = new OutboxMessage(msgId, "OrderCreated", Encoding.UTF8.GetBytes("{\"id\":1}"), null, null, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var meta = new OutboxMessageMetadata(corrId.ToString(), null, null, new[] { new MetadataEntry("k", "v") });

        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        var env = endpoint.PublishedMessage.Should().BeOfType<Dictionary<string, object?>>().Subject;
        env["payload"].Should().Be("{\"id\":1}");
        env["messageType"].Should().Be("OrderCreated");
        endpoint.LastPublishContext!.Received(1).MessageId = msgId;
        endpoint.LastPublishContext!.Received(1).CorrelationId = corrId;
        endpoint.LastHeaders.Received(1).Set("outbox.message_type", "OrderCreated");
        endpoint.LastHeaders.Received(1).Set("k", "v");
    }

    [Fact]
    public async Task PublishRawAsync_WithTypeResolverAndSerializer_PublishesTypedInstanceForUrnRouting()
    {
        var endpoint = new CapturingPublishEndpoint();
        var resolver = new InMemoryMessageTypeResolver([("orders.typed.v1", typeof(SampleTypedOrderEvent))]);
        var serializer = new DefaultOutboxJsonSerializer();
        var publisher = new MassTransitBrokerPublisher(endpoint, resolver, serializer);

        var expectedEvent = new SampleTypedOrderEvent(77, "Confirmed");
        var payload = serializer.Serialize(expectedEvent);
        var msgId = Guid.NewGuid();
        var msg = new OutboxMessage(msgId, "orders.typed.v1", payload, null, null, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);

        var result = await publisher.PublishRawAsync(msg, new OutboxMessageMetadata(null, null, null), new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        endpoint.PublishedMessageType.Should().Be<SampleTypedOrderEvent>();
        endpoint.PublishedMessage.Should().Be(expectedEvent);
        endpoint.LastPublishContext!.Received(1).MessageId = msgId;
    }

    [Fact]
    public async Task PublishRawAsync_WithNonUtf8BinaryPayload_EncodesEnvelopeAsBase64WithoutCorruption()
    {
        var endpoint = new CapturingPublishEndpoint();
        var publisher = new MassTransitBrokerPublisher(endpoint);

        byte[] binaryBytes = [0xFF, 0xFE, 0x80, 0x00, 0x42];
        var msg = new OutboxMessage(Guid.NewGuid(), "proto.binary", binaryBytes, null, null, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);

        var result = await publisher.PublishRawAsync(msg, new OutboxMessageMetadata(null, null, null), new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        var env = endpoint.PublishedMessage.Should().BeOfType<Dictionary<string, object?>>().Subject;
        env["payloadEncoding"].Should().Be("base64");
        Convert.FromBase64String((string)env["payload"]!).Should().Equal(binaryBytes);
    }

    [Fact]
    public async Task PublishRawAsync_Should_Handle_Invalid_CorrelationId_Guid()
    {
        var endpoint = new CapturingPublishEndpoint();
        var publisher = new MassTransitBrokerPublisher(endpoint);

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", Array.Empty<byte>(), null, null, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var meta = new OutboxMessageMetadata("not-a-guid", null, null, new[] { new MetadataEntry("k", "v") });
        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        endpoint.LastPublishContext!.DidNotReceive().CorrelationId = Arg.Any<Guid?>();
        endpoint.LastHeaders.Received(1).Set("outbox.message_type", "alias");
        endpoint.LastHeaders.Received(1).Set("k", "v");
    }

    [Fact]
    public async Task PublishRawAsync_Should_Fail()
    {
        var endpoint = new ThrowingFakePublishEndpoint();
        var publisher = new MassTransitBrokerPublisher(endpoint);

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", Array.Empty<byte>(), null, null, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var meta = new OutboxMessageMetadata(null, null, null);
        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
    }

    [Fact]
    public void Constructor_NullArguments_ThrowArgumentNullException()
    {
        Action act1 = () => _ = new MassTransitBrokerPublisher((IPublishEndpoint)null!);
        act1.Should().Throw<ArgumentNullException>().WithParameterName("publishEndpoint");

        Action act2 = () => _ = new MassTransitBrokerPublisher((IServiceScopeFactory)null!);
        act2.Should().Throw<ArgumentNullException>().WithParameterName("scopeFactory");

        Action actNullServices = () => MassTransitOutboxServiceCollectionExtensions.AddOutboxMassTransitPublisher(null!);
        var ex = actNullServices.Should().Throw<ArgumentNullException>().WithParameterName("services").Which;
        ex.StackTrace.Should().NotContain("ServiceCollectionServiceExtensions");
    }

    [Fact]
    public async Task PublishAsync_WithScopeFactoryAndCancellationAndNullBatch_HandledCorrectly()
    {
        var endpoint = new CapturingPublishEndpoint();
        var services = new ServiceCollection();
        services.AddScoped<IPublishEndpoint>(_ => endpoint);
        using var sp = services.BuildServiceProvider();

        var publisher = new MassTransitBrokerPublisher(sp.GetRequiredService<IServiceScopeFactory>());
        var r = await publisher.PublishAsync(
            new MessageEnvelope<string>("scoped-msg", default),
            new DispatchContext(CancellationToken.None, 1));
        r.Success.Should().BeTrue();
        endpoint.PublishedMessage.Should().Be("scoped-msg");

        Func<Task> nullBatch = async () => await publisher.PublishBatchAsync<string>(null!, new DispatchContext(CancellationToken.None, 1));
        await nullBatch.Should().ThrowExactlyAsync<ArgumentNullException>().WithParameterName("messages");

        using var cts = new CancellationTokenSource();
        cts.Cancel();
        var cancelPub = new MassTransitBrokerPublisher(new CancelingFakePublishEndpoint(cts.Token));
        var cancelResult = await cancelPub.PublishAsync(
            new MessageEnvelope<string>("x", default),
            new DispatchContext(cts.Token, 1));
        cancelResult.Success.Should().BeFalse();
        cancelResult.ShouldRetry.Should().BeTrue();
        cancelResult.IncrementRetryCount.Should().BeFalse();
    }

    [Fact]
    public async Task PublishRawAsync_CancellationJsonExceptionNullDeserializedAndMetadataPrecedence_HandledCorrectly()
    {
        // 1. Metadata overrides message CorrelationId/CausationId/TenantId/CompanyId; message fallbacks used when metadata is null
        var endpoint = new CapturingPublishEndpoint();
        var publisher = new MassTransitBrokerPublisher(endpoint);
        var metaCorr = Guid.NewGuid();
        var metaCause = Guid.NewGuid();
        var msgCorr = Guid.NewGuid();
        var msgCause = Guid.NewGuid();

        var msg = new OutboxMessage(Guid.NewGuid(), "evt", Encoding.UTF8.GetBytes("{}"), msgCorr.ToString(), msgCause.ToString(), ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null)
        {
            TenantId = "msg-t",
            CompanyId = "msg-c"
        };
        var metaOverride = new OutboxMessageMetadata(metaCorr.ToString(), metaCause.ToString(), null, tenantId: "meta-t", companyId: "meta-c");
        (await publisher.PublishRawAsync(msg, metaOverride, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        endpoint.LastPublishContext!.Received(1).CorrelationId = metaCorr;
        endpoint.LastPublishContext!.Received(1).InitiatorId = metaCause;
        endpoint.LastHeaders.Received(1).Set("x-tenant-id", "meta-t");
        endpoint.LastHeaders.Received(1).Set("x-company-id", "meta-c");

        var endpoint2 = new CapturingPublishEndpoint();
        var publisher2 = new MassTransitBrokerPublisher(endpoint2);
        msg = msg with { CorrelationId = msgCorr.ToString(), CausationId = msgCause.ToString() };
        (await publisher2.PublishRawAsync(msg, default, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        endpoint2.LastPublishContext!.Received(1).CorrelationId = msgCorr;
        endpoint2.LastPublishContext!.Received(1).InitiatorId = msgCause;
        endpoint2.LastHeaders.Received(1).Set("x-tenant-id", "msg-t");
        endpoint2.LastHeaders.Received(1).Set("x-company-id", "msg-c");

        // 2. Whitespace TenantId/CompanyId skipped
        var endpointWs = new CapturingPublishEndpoint();
        var publisherWs = new MassTransitBrokerPublisher(endpointWs);
        var msgWs = new OutboxMessage(Guid.NewGuid(), "evt", Encoding.UTF8.GetBytes("{}"), null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null)
        {
            TenantId = "   ",
            CompanyId = "   "
        };
        (await publisherWs.PublishRawAsync(msgWs, default, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        endpointWs.LastHeaders.DidNotReceive().Set("x-tenant-id", Arg.Any<object>());
        endpointWs.LastHeaders.DidNotReceive().Set("x-company-id", Arg.Any<object>());

        // 3. TypeResolver without serializer or null deserialized result falls back to envelope
        var resolver = new InMemoryMessageTypeResolver([("orders.typed.v1", typeof(SampleTypedOrderEvent))]);
        var noSerializerPub = new MassTransitBrokerPublisher(endpointWs, resolver, serializer: null);
        var msgTyped = new OutboxMessage(Guid.NewGuid(), "orders.typed.v1", Encoding.UTF8.GetBytes("{\"Id\":1,\"Status\":\"Ok\"}"), null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null);
        (await noSerializerPub.PublishRawAsync(msgTyped, default, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        endpointWs.PublishedMessage.Should().BeOfType<Dictionary<string, object?>>();

        var nullDeserializedPub = new MassTransitBrokerPublisher(endpointWs, resolver, new NullOrThrowingSerializer(throwJson: false));
        (await nullDeserializedPub.PublishRawAsync(msgTyped, default, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        endpointWs.PublishedMessage.Should().BeOfType<Dictionary<string, object?>>();

        // 4. JsonException during deserialization returns FailFatal
        var throwingDeserializedPub = new MassTransitBrokerPublisher(endpointWs, resolver, new NullOrThrowingSerializer(throwJson: true));
        var jsonFail = await throwingDeserializedPub.PublishRawAsync(msgTyped, default, new DispatchContext(CancellationToken.None, 1));
        jsonFail.Success.Should().BeFalse();
        jsonFail.ShouldRetry.Should().BeFalse();

        // 5. Cancellation during PublishRawAsync returns FailAndRetry without increment
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        var cancelRawPub = new MassTransitBrokerPublisher(new CancelingFakePublishEndpoint(cts.Token));
        var cancelRaw = await cancelRawPub.PublishRawAsync(msgWs, default, new DispatchContext(cts.Token, 1));
        cancelRaw.Success.Should().BeFalse();
        cancelRaw.ShouldRetry.Should().BeTrue();
        cancelRaw.IncrementRetryCount.Should().BeFalse();
    }

    private sealed class NullOrThrowingSerializer(bool throwJson) : IOutboxSerializer
    {
        public ReadOnlyMemory<byte> Serialize<TMessage>(TMessage message) => Array.Empty<byte>();
        public void Serialize<TMessage>(TMessage message, System.Buffers.IBufferWriter<byte> buffer) { }
        public TMessage Deserialize<TMessage>(ReadOnlySpan<byte> data) =>
            throwJson ? throw new System.Text.Json.JsonException("bad json") : default!;
    }
}
