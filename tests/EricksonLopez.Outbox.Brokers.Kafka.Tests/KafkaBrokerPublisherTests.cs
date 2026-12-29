// Copyright © Erickson Lopez. MIT License.
#pragma warning disable CA2012 // NSubstitute generates ValueTasks that aren't awaited in Returns()
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using Confluent.Kafka;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Brokers.Kafka;
using EricksonLopez.Outbox.MultiTenancy;
using EricksonLopez.Outbox.Serialization;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Brokers;

public class KafkaBrokerPublisherTests
{
    [Fact]
    public void Constructor_NullGuards()
    {
        var producer = Substitute.For<IProducer<byte[], byte[]>>();
        var serializer = Substitute.For<IOutboxSerializer>();

        Action act1 = () => { _ = new KafkaBrokerPublisher(null!, serializer, "topic"); };
        act1.Should().Throw<ArgumentNullException>().WithParameterName("producer");

        Action act2 = () => { _ = new KafkaBrokerPublisher(producer, null!, "topic"); };
        act2.Should().Throw<ArgumentNullException>().WithParameterName("serializer");

        Action act3 = () => { _ = new KafkaBrokerPublisher(producer, serializer, "   "); };
        act3.Should().Throw<ArgumentException>().WithParameterName("defaultTopic");
    }

    [Fact]
    public void BrokerSystemName_And_ITypedBrokerPublisher_AreImplemented()
    {
        var producer = Substitute.For<IProducer<byte[], byte[]>>();
        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new KafkaBrokerPublisher(producer, serializer, "topic");

        ((IBrokerPublisher)publisher).BrokerSystemName.Should().Be("kafka");
        publisher.Should().BeAssignableTo<ITypedBrokerPublisher>();
    }

    [Fact]
    public async Task PublishAsync_WhenNoPartitionKeyAndNoCorrelationId_UsesEmptyByteArrayKey()
    {
        var producer = Substitute.For<IProducer<byte[], byte[]>>();
        var serializer = Substitute.For<IOutboxSerializer>();
        serializer.Serialize("data").Returns(new byte[] { 1 });

        var publisher = new KafkaBrokerPublisher(producer, serializer, "topic");
        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, null));

        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));
        result.Success.Should().BeTrue();

        await producer.Received(1).ProduceAsync("topic", Arg.Is<Message<byte[], byte[]>>(m =>
            m.Key != null && m.Key.Length == 0 &&
            m.Headers != null && m.Headers.Count == 0
        ), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishRawAsync_WhenCorrelationIdIsNull_IncludesMessageIdAndMessageTypeAndUsesMessageIdAsKey()
    {
        var producer = Substitute.For<IProducer<byte[], byte[]>>();
        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new KafkaBrokerPublisher(producer, serializer, "topic");

        var msgId = Guid.NewGuid();
        var msg = new OutboxMessage(msgId, "order.created", new byte[] { 1 }, null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var meta = new OutboxMessageMetadata(null, null, null);

        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));
        result.Success.Should().BeTrue();

        await producer.Received(1).ProduceAsync("topic", Arg.Is<Message<byte[], byte[]>>(m =>
            m.Key != null &&
            Encoding.UTF8.GetString(m.Key) == msgId.ToString() &&
            m.Headers != null &&
            m.Headers.Count == 2 &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("message_id")) == msgId.ToString() &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("message_type")) == "order.created" &&
            !m.Headers.Any(h => h.Key == "correlation_id")
        ), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_Should_Succeed()
    {
        var producer = Substitute.For<IProducer<byte[], byte[]>>();
        var serializer = Substitute.For<IOutboxSerializer>();
        serializer.Serialize("data").Returns(new byte[] { 1, 2, 3 });

        var publisher = new KafkaBrokerPublisher(producer, serializer, "topic");

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata("corr", "caus", "type", new[] { new MetadataEntry("k", "v") }));
        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        await producer.Received(1).ProduceAsync("topic", Arg.Is<Message<byte[], byte[]>>(m =>
            m.Headers != null &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("CorrelationId")) == "corr" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("CausationId")) == "caus" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("MessageType")) == "type" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("k")) == "v" &&
            Encoding.UTF8.GetString(m.Key) == "corr"
        ), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_Should_Use_Overrides_For_Topic_And_PartitionKey()
    {
        var producer = Substitute.For<IProducer<byte[], byte[]>>();
        var serializer = Substitute.For<IOutboxSerializer>();
        serializer.Serialize("data").Returns(new byte[] { 1, 2, 3 });

        var publisher = new KafkaBrokerPublisher(producer, serializer, "default_topic");

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata("corr", "caus", "type", new[]
        {
            new MetadataEntry("Kafka-Partition-Key", "my_partition"),
            new MetadataEntry("Kafka-Topic", "my_topic")
        }));

        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));
        result.Success.Should().BeTrue();

        await producer.Received(1).ProduceAsync("my_topic", Arg.Is<Message<byte[], byte[]>>(m =>
            m.Key != null && Encoding.UTF8.GetString(m.Key) == "my_partition"
        ), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishRawAsync_Should_Use_Overrides_For_Topic_And_AggregateCorrelationKey()
    {
        var producer = Substitute.For<IProducer<byte[], byte[]>>();
        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new KafkaBrokerPublisher(producer, serializer, "default_topic");

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", Array.Empty<byte>(), null, null, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var meta = new OutboxMessageMetadata("corr", "caus", "type", new[]
        {
            new MetadataEntry("Kafka-Topic", "my_topic")
        });

        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));
        result.Success.Should().BeTrue();

        await producer.Received(1).ProduceAsync("my_topic", Arg.Is<Message<byte[], byte[]>>(m =>
            m.Key != null &&
            Encoding.UTF8.GetString(m.Key) == "corr" &&
            m.Headers != null &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("message_id")) == msg.Id.ToString() &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("message_type")) == "alias" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("correlation_id")) == "corr" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("causation_id")) == "caus" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("Kafka-Topic")) == "my_topic"
        ), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishRawAsync_ResolvesPartitionKeyFallbackChain_AndPropagatesTracingAndTenantHeaders()
    {
        var producer = Substitute.For<IProducer<byte[], byte[]>>();
        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new KafkaBrokerPublisher(producer, serializer, "orders");

        // 1. Explicit Kafka-Partition-Key wins over CorrelationId & TenantId
        var msg1 = new OutboxMessage(Guid.NewGuid(), "order.paid", new byte[] { 7 }, "corr-1", "cmd-1", ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null)
        {
            TenantId = "tenant-1",
            CompanyId = "company-1"
        };
        var meta1 = new OutboxMessageMetadata("corr-1", "cmd-1", "order.paid", new[]
        {
            new MetadataEntry("Kafka-Partition-Key", "explicit-key"),
            new MetadataEntry("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
            new MetadataEntry("tracestate", "rojo=00f067aa0ba902b7")
        });

        var r1 = await publisher.PublishRawAsync(msg1, meta1, new DispatchContext(CancellationToken.None, 1));
        r1.Success.Should().BeTrue();

        await producer.Received(1).ProduceAsync("orders", Arg.Is<Message<byte[], byte[]>>(m =>
            Encoding.UTF8.GetString(m.Key) == "explicit-key" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("tenant_id")) == "tenant-1" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("company_id")) == "company-1" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("traceparent")) == "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("tracestate")) == "rojo=00f067aa0ba902b7"
        ), Arg.Any<CancellationToken>());

        // 2. TenantId wins when Kafka-Partition-Key and CorrelationId are absent
        var msg2 = new OutboxMessage(Guid.NewGuid(), "tenant.audit", new byte[] { 8 }, null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null)
        {
            TenantId = "tenant-42"
        };
        var r2 = await publisher.PublishRawAsync(msg2, new OutboxMessageMetadata(null, null, null), new DispatchContext(CancellationToken.None, 1));
        r2.Success.Should().BeTrue();

        await producer.Received(1).ProduceAsync("orders", Arg.Is<Message<byte[], byte[]>>(m =>
            Encoding.UTF8.GetString(m.Key) == "tenant-42"
        ), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_Should_Fail_And_Retry_On_TransientProduceException()
    {
        var producer = Substitute.For<IProducer<byte[], byte[]>>();
        var ex = new ProduceException<byte[], byte[]>(new Error(ErrorCode.BrokerNotAvailable), null);
        producer.ProduceAsync(Arg.Any<string>(), Arg.Any<Message<byte[], byte[]>>(), Arg.Any<CancellationToken>()).ThrowsAsync(ex);

        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new KafkaBrokerPublisher(producer, serializer, "topic");

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, null));
        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
    }

    [Theory]
    [InlineData(ErrorCode.MsgSizeTooLarge, 1)]
    [InlineData(ErrorCode.TopicAuthorizationFailed, 1)]
    [InlineData(ErrorCode.SecurityDisabled, 1)]
    [InlineData(ErrorCode.SaslAuthenticationFailed, 1)]
    [InlineData(ErrorCode.TopicException, 1)]
    [InlineData(ErrorCode.Local_UnknownTopic, 1)]
    [InlineData(ErrorCode.UnknownTopicOrPart, 3)]
    public async Task PublishRawAsync_WhenFatalKafkaProduceException_ReturnsFailFatal(ErrorCode code, int attempt)
    {
        var producer = Substitute.For<IProducer<byte[], byte[]>>();
        var ex = new ProduceException<byte[], byte[]>(new Error(code), null);
        producer.ProduceAsync(Arg.Any<string>(), Arg.Any<Message<byte[], byte[]>>(), Arg.Any<CancellationToken>()).ThrowsAsync(ex);

        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new KafkaBrokerPublisher(producer, serializer, "topic");

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", Array.Empty<byte>(), null, null, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var result = await publisher.PublishRawAsync(msg, default, new DispatchContext(CancellationToken.None, attempt));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeFalse();
        result.Error.Should().BeSameAs(ex);
    }

    [Fact]
    public async Task PublishRawAsync_WhenCancelledDuringShutdown_ReturnsFailAndRetryWithoutIncrementingRetryCount()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var producer = Substitute.For<IProducer<byte[], byte[]>>();
        producer.ProduceAsync(Arg.Any<string>(), Arg.Any<Message<byte[], byte[]>>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new TaskCanceledException("SIGTERM shutdown"));

        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new KafkaBrokerPublisher(producer, serializer, "topic");

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", new byte[] { 1 }, null, null, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var result = await publisher.PublishRawAsync(msg, default, new DispatchContext(cts.Token, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
        result.IncrementRetryCount.Should().BeFalse();
    }

    [Fact]
    public async Task PublishAsync_Should_Fail_Fatal_On_Other_Errors()
    {
        var producer = Substitute.For<IProducer<byte[], byte[]>>();
        producer.ProduceAsync(Arg.Any<string>(), Arg.Any<Message<byte[], byte[]>>(), Arg.Any<CancellationToken>()).ThrowsAsync(new InvalidOperationException("fatal"));

        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new KafkaBrokerPublisher(producer, serializer, "topic");

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, null));
        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeFalse();
        result.Error.Should().BeOfType<InvalidOperationException>().Which.Message.Should().Be("fatal");

        // Also test synchronous exceptions from serializer
        serializer.Serialize("data").Throws(new InvalidOperationException("Sync exception"));
        var result2 = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));
        result2.Success.Should().BeFalse();
        result2.ShouldRetry.Should().BeFalse();
        result2.Error.Should().BeOfType<InvalidOperationException>().Which.Message.Should().Be("Sync exception");
    }

    [Fact]
    public async Task PublishAsync_Should_PropagateCancellationToken_ToProducer()
    {
        var producer = Substitute.For<IProducer<byte[], byte[]>>();
        var serializer = Substitute.For<IOutboxSerializer>();
        serializer.Serialize("data").Returns(new byte[] { 1, 2, 3 });

        var publisher = new KafkaBrokerPublisher(producer, serializer, "topic");

        using var cts = new CancellationTokenSource();
        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata("corr", "caus", "type", null));
        var result = await publisher.PublishAsync(msg, new DispatchContext(cts.Token, 1));

        result.Success.Should().BeTrue();
        await producer.Received(1).ProduceAsync("topic", Arg.Is<Message<byte[], byte[]>>(m =>
            m.Value != null &&
            m.Value.Length == 3 &&
            m.Headers != null &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("CorrelationId")) == "corr" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("CausationId")) == "caus" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("MessageType")) == "type"
        ), cts.Token);
    }

    [Fact]
    public async Task PublishBatchAsync_Should_PublishAllMessagesToKafkaTopic()
    {
        var producer = Substitute.For<IProducer<byte[], byte[]>>();
        var serializer = Substitute.For<IOutboxSerializer>();
        serializer.Serialize(Arg.Any<string>()).Returns(new byte[] { 1, 2, 3 });
        var publisher = new KafkaBrokerPublisher(producer, serializer, "topic");

        var msg1 = new MessageEnvelope<string>("data1", new OutboxMessageMetadata("c1", null, "t1"));
        var msg2 = new MessageEnvelope<string>("data2", new OutboxMessageMetadata("c2", null, "t2"));
        var result = await publisher.PublishBatchAsync(new[] { msg1, msg2 }, new DispatchContext(CancellationToken.None, 1));

        result.Count.Should().Be(2);
        result[0].Success.Should().BeTrue();
        result[1].Success.Should().BeTrue();

        await producer.Received(2).ProduceAsync("topic", Arg.Is<Message<byte[], byte[]>>(m => m.Headers != null), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishRawAsync_Should_Succeed()
    {
        var producer = Substitute.For<IProducer<byte[], byte[]>>();
        var serializer = Substitute.For<IOutboxSerializer>();

        var publisher = new KafkaBrokerPublisher(producer, serializer, "topic");

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", Array.Empty<byte>(), null, null, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var meta = new OutboxMessageMetadata("corr", "caus", "type", new[] { new MetadataEntry("k", "v") });
        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        await producer.Received(1).ProduceAsync("topic", Arg.Is<Message<byte[], byte[]>>(m =>
            m.Headers != null &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("message_id")) == msg.Id.ToString() &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("correlation_id")) == "corr" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("causation_id")) == "caus" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("message_type")) == "alias" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("k")) == "v"
        ), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishRawAsync_Should_Fail()
    {
        var producer = Substitute.For<IProducer<byte[], byte[]>>();
        var ex = new ProduceException<byte[], byte[]>(new Error(ErrorCode.BrokerNotAvailable), null);
        producer.ProduceAsync(Arg.Any<string>(), Arg.Any<Message<byte[], byte[]>>(), Arg.Any<CancellationToken>()).ThrowsAsync(ex);

        var serializer = Substitute.For<IOutboxSerializer>();

        var publisher = new KafkaBrokerPublisher(producer, serializer, "topic");

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", Array.Empty<byte>(), null, null, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var meta = new OutboxMessageMetadata(null, null, null);
        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
    }

    [Fact]
    public async Task PublishRawAsync_Should_Fail_Fatal_On_Other_Errors()
    {
        var producer = Substitute.For<IProducer<byte[], byte[]>>();
        producer.ProduceAsync(Arg.Any<string>(), Arg.Any<Message<byte[], byte[]>>(), Arg.Any<CancellationToken>()).ThrowsAsync(new InvalidOperationException("fatal"));

        var serializer = Substitute.For<IOutboxSerializer>();

        var publisher = new KafkaBrokerPublisher(producer, serializer, "topic");

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", Array.Empty<byte>(), null, null, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var meta = new OutboxMessageMetadata(null, null, null);
        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeFalse();
        result.Error.Should().BeOfType<InvalidOperationException>().Which.Message.Should().Be("fatal");

        // Also test synchronous exceptions
        producer.ProduceAsync(Arg.Any<string>(), Arg.Any<Message<byte[], byte[]>>(), Arg.Any<CancellationToken>()).Throws(new InvalidOperationException("Sync exception"));
        var result2 = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));
        result2.Success.Should().BeFalse();
        result2.ShouldRetry.Should().BeFalse();
        result2.Error.Should().BeOfType<InvalidOperationException>().Which.Message.Should().Be("Sync exception");
    }

    [Fact]
    public async Task PublishRawAsync_WhenTenantBrokerRouterConfigured_ProducesToResolvedTenantTopic()
    {
        var producer = Substitute.For<IProducer<byte[], byte[]>>();
        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new KafkaBrokerPublisher(producer, serializer, "orders");

        var router = Substitute.For<ITenantBrokerRouter>();
        router.ResolveDestination("tenant-acme", "orders", "order.created")
            .Returns("tenant-acme.orders");

        var msg = new OutboxMessage(
            Guid.NewGuid(),
            "order.created",
            new byte[] { 1, 2, 3 },
            "corr-1",
            null,
            ReadOnlyMemory<byte>.Empty,
            DateTimeOffset.UtcNow,
            null,
            null,
            0,
            0,
            null)
        {
            TenantId = "tenant-acme"
        };

        var result = await publisher.PublishRawAsync(
            msg,
            new OutboxMessageMetadata("corr-1", null, "order.created"),
            new DispatchContext(CancellationToken.None, 1, router));

        result.Success.Should().BeTrue();
        await producer.Received(1).ProduceAsync(
            "tenant-acme.orders",
            Arg.Is<Message<byte[], byte[]>>(m =>
                m.Headers != null &&
                Encoding.UTF8.GetString(m.Headers.GetLastBytes("tenant_id")) == "tenant-acme"),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_WithTenantCompanyRouterAndEmptyTopicOverride_UsesPrecedenceAndHeaders()
    {
        var producer = Substitute.For<IProducer<byte[], byte[]>>();
        var serializer = Substitute.For<IOutboxSerializer>();
        serializer.Serialize("data").Returns(new byte[] { 1 });
        var publisher = new KafkaBrokerPublisher(producer, serializer, "orders");

        var router = Substitute.For<ITenantBrokerRouter>();
        router.ResolveDestination("tenant-1", "orders", "custom.type").Returns("tenant-1.orders");

        // 1. TenantId fallback for partition key when CorrelationId is null; empty Kafka-Topic falls back to default
        var meta1 = new OutboxMessageMetadata(
            correlationId: null,
            causationId: null,
            messageType: "custom.type",
            tenantId: "tenant-1",
            companyId: "company-1",
            entries: new[] { new MetadataEntry("Kafka-Topic", "") });

        var r1 = await publisher.PublishAsync(
            new MessageEnvelope<string>("data", meta1),
            new DispatchContext(CancellationToken.None, 1, router));

        r1.Success.Should().BeTrue();
        await producer.Received(1).ProduceAsync("tenant-1.orders", Arg.Is<Message<byte[], byte[]>>(m =>
            Encoding.UTF8.GetString(m.Key) == "tenant-1" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("TenantId")) == "tenant-1" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("CompanyId")) == "company-1"),
            Arg.Any<CancellationToken>());

        // 2. CorrelationId beats TenantId for partition key
        var meta2 = new OutboxMessageMetadata("corr-win", null, null, tenantId: "tenant-1");
        var r2 = await publisher.PublishAsync(new MessageEnvelope<string>("data", meta2), new DispatchContext(CancellationToken.None, 1));
        r2.Success.Should().BeTrue();
        await producer.Received(1).ProduceAsync("orders", Arg.Is<Message<byte[], byte[]>>(m =>
            Encoding.UTF8.GetString(m.Key) == "corr-win"),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_WhenCancelledOrFatalKafkaError_ReturnsExpectedDispatchResult()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var producer = Substitute.For<IProducer<byte[], byte[]>>();
        producer.ProduceAsync(Arg.Any<string>(), Arg.Any<Message<byte[], byte[]>>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new TaskCanceledException("shutdown"));
        var serializer = Substitute.For<IOutboxSerializer>();
        serializer.Serialize("data").Returns(new byte[] { 1 });

        var publisher = new KafkaBrokerPublisher(producer, serializer, "topic");
        var cancelResult = await publisher.PublishAsync(
            new MessageEnvelope<string>("data", default),
            new DispatchContext(cts.Token, 1));

        cancelResult.Success.Should().BeFalse();
        cancelResult.ShouldRetry.Should().BeTrue();
        cancelResult.IncrementRetryCount.Should().BeFalse();

        producer.ProduceAsync(Arg.Any<string>(), Arg.Any<Message<byte[], byte[]>>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new ProduceException<byte[], byte[]>(new Error(ErrorCode.MsgSizeTooLarge), null));
        var fatalResult = await publisher.PublishAsync(
            new MessageEnvelope<string>("data", default),
            new DispatchContext(CancellationToken.None, 1));

        fatalResult.Success.Should().BeFalse();
        fatalResult.ShouldRetry.Should().BeFalse();
    }

    [Fact]
    public async Task PublishRawAsync_MetadataOverridesMessageFieldsAndUnknownTopicBelowAttempt3Retries()
    {
        var producer = Substitute.For<IProducer<byte[], byte[]>>();
        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new KafkaBrokerPublisher(producer, serializer, "orders");

        // 1. Metadata overrides message CorrelationId/CausationId/TenantId/CompanyId
        var msg1 = new OutboxMessage(Guid.NewGuid(), "evt", new byte[] { 1 }, "msg-corr", "msg-caus", ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null)
        {
            TenantId = "msg-tenant",
            CompanyId = "msg-company"
        };
        var meta1 = new OutboxMessageMetadata("meta-corr", "meta-caus", null, tenantId: "meta-tenant", companyId: "meta-company");
        (await publisher.PublishRawAsync(msg1, meta1, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();

        await producer.Received(1).ProduceAsync("orders", Arg.Is<Message<byte[], byte[]>>(m =>
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("correlation_id")) == "meta-corr" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("causation_id")) == "meta-caus" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("tenant_id")) == "meta-tenant" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("company_id")) == "meta-company"),
            Arg.Any<CancellationToken>());

        // 2. Message fields used when metadata fields are null; null MessageType defaults to empty string
        var msgNullType = new OutboxMessage(Guid.NewGuid(), null!, new byte[] { 2 }, "msg-corr-2", "msg-caus-2", ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null)
        {
            TenantId = "msg-tenant-2",
            CompanyId = "msg-company-2"
        };
        (await publisher.PublishRawAsync(msgNullType, default, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();

        await producer.Received(1).ProduceAsync("orders", Arg.Is<Message<byte[], byte[]>>(m =>
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("message_type")) == string.Empty &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("correlation_id")) == "msg-corr-2" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("causation_id")) == "msg-caus-2" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("tenant_id")) == "msg-tenant-2" &&
            Encoding.UTF8.GetString(m.Headers.GetLastBytes("company_id")) == "msg-company-2"),
            Arg.Any<CancellationToken>());

        // 3. UnknownTopicOrPart with attempt < 3 retries instead of fatal
        producer.ProduceAsync(Arg.Any<string>(), Arg.Any<Message<byte[], byte[]>>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new ProduceException<byte[], byte[]>(new Error(ErrorCode.UnknownTopicOrPart), null));
        var retryResult = await publisher.PublishRawAsync(msg1, default, new DispatchContext(CancellationToken.None, 2));
        retryResult.Success.Should().BeFalse();
        retryResult.ShouldRetry.Should().BeTrue();
    }
}
