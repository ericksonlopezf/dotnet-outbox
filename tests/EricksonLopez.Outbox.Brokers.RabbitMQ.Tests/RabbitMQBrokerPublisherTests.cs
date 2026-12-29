// Copyright © Erickson Lopez. MIT License.
#pragma warning disable CA2012 // NSubstitute generates ValueTasks that aren't awaited in Returns()
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.MultiTenancy;
using EricksonLopez.Outbox.RabbitMQ;
using EricksonLopez.Outbox.Serialization;
using NSubstitute;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Brokers;

public class RabbitMQBrokerPublisherTests
{
    [Fact]
    public void Constructor_NullGuards()
    {
        var channel = Substitute.For<IChannel>();
        var serializer = Substitute.For<IOutboxSerializer>();

        Action act1 = () => { _ = new RabbitMQBrokerPublisher(null!, serializer); };
        act1.Should().Throw<ArgumentNullException>().WithParameterName("channel");

        Action act2 = () => { _ = new RabbitMQBrokerPublisher(channel, null!); };
        act2.Should().Throw<ArgumentNullException>().WithParameterName("serializer");

        Action act3 = () => { _ = new RabbitMQBrokerPublisher(channel, serializer, null!); };
        act3.Should().Throw<ArgumentNullException>().WithParameterName("exchangeName");
    }

    [Fact]
    public void BrokerSystemName_And_ITypedBrokerPublisher_AreImplemented()
    {
        var channel = Substitute.For<IChannel>();
        var serializer = Substitute.For<IOutboxSerializer>();
        using var publisher = new RabbitMQBrokerPublisher(channel, serializer);

        ((IBrokerPublisher)publisher).BrokerSystemName.Should().Be("rabbitmq");
        publisher.Should().BeAssignableTo<ITypedBrokerPublisher>();
    }

    [Fact]
    public async Task Constructor_DefaultExchangeName_UsesOutboxExchange()
    {
        var channel = Substitute.For<IChannel>();
        var serializer = Substitute.For<IOutboxSerializer>();
        serializer.Serialize("data").Returns(new byte[] { 1 });

        using var publisher = new RabbitMQBrokerPublisher(channel, serializer);
        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata("corr", "caus", "type"));

        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));
        result.Success.Should().BeTrue();

        await channel.Received(1).BasicPublishAsync(
            "outbox.exchange",
            "type",
            true,
            Arg.Any<BasicProperties>(),
            Arg.Any<ReadOnlyMemory<byte>>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_WhenMessageTypeIsNull_PublishesWithEmptyRoutingKey()
    {
        var channel = Substitute.For<IChannel>();
        var serializer = Substitute.For<IOutboxSerializer>();
        serializer.Serialize("data").Returns(new byte[] { 1 });

        using var publisher = new RabbitMQBrokerPublisher(channel, serializer, "exchange");
        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, null));

        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));
        result.Success.Should().BeTrue();

        await channel.Received(1).BasicPublishAsync(
            "exchange",
            "",
            true,
            Arg.Any<BasicProperties>(),
            Arg.Any<ReadOnlyMemory<byte>>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_WhenMessageIsValid_PublishesToChannel()
    {
        var channel = Substitute.For<IChannel>();
        var serializer = Substitute.For<IOutboxSerializer>();
        serializer.Serialize("data").Returns(new byte[] { 1, 2, 3 });

        using var publisher = new RabbitMQBrokerPublisher(channel, serializer, "exchange");

        var msg = new MessageEnvelope<string>(
            "data",
            new OutboxMessageMetadata("corr", "caus", "type", "tenant-1", "company-1", new[] { new MetadataEntry("k", "v") }));
        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        await channel.Received(1).BasicPublishAsync("exchange", "type", true, Arg.Is<BasicProperties>(p =>
            p.DeliveryMode == DeliveryModes.Persistent &&
            !string.IsNullOrEmpty(p.MessageId) &&
            p.Type == "type" &&
            p.CorrelationId == "corr" &&
            p.Headers != null &&
            p.Headers["causation_id"] as string == "caus" &&
            p.Headers["tenant_id"] as string == "tenant-1" &&
            p.Headers["company_id"] as string == "company-1" &&
            p.Headers["k"] as string == "v"
        ), Arg.Is<ReadOnlyMemory<byte>>(b => b.Length == 3), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_WhenCancellationTokenProvided_PropagatesToChannel()
    {
        var channel = Substitute.For<IChannel>();
        var serializer = Substitute.For<IOutboxSerializer>();
        serializer.Serialize("data").Returns(new byte[] { 1, 2, 3 });

        using var publisher = new RabbitMQBrokerPublisher(channel, serializer, "exchange");

        using var cts = new CancellationTokenSource();
        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata("corr", "caus", "type", null));
        var result = await publisher.PublishAsync(msg, new DispatchContext(cts.Token, 1));

        result.Success.Should().BeTrue();
        await channel.Received(1).BasicPublishAsync(
            "exchange",
            "type",
            true,
            Arg.Is<BasicProperties>(p => p.CorrelationId == "corr"),
            Arg.Is<ReadOnlyMemory<byte>>(b => b.Length == 3),
            cts.Token);
    }

    [Fact]
    public async Task PublishAsync_WhenChannelThrows_ReturnsFailAndRetry()
    {
        var channel = Substitute.For<IChannel>();
        var expectedEx = new InvalidOperationException("Broker disconnected");
        _ = channel.BasicPublishAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<BasicProperties>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromException(expectedEx));

        var serializer = Substitute.For<IOutboxSerializer>();
        using var publisher = new RabbitMQBrokerPublisher(channel, serializer, "exchange");

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, null));
        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
        result.Error.Should().BeSameAs(expectedEx);
    }

    [Fact]
    public async Task PublishBatchAsync_WhenMultipleMessages_PublishesAllToChannel()
    {
        var channel = Substitute.For<IChannel>();
        var serializer = Substitute.For<IOutboxSerializer>();
        serializer.Serialize(Arg.Any<string>()).Returns(new byte[] { 1 });
        using var publisher = new RabbitMQBrokerPublisher(channel, serializer, "exchange");

        var msg1 = new MessageEnvelope<string>("data1", new OutboxMessageMetadata("c1", null, "t1"));
        var msg2 = new MessageEnvelope<string>("data2", new OutboxMessageMetadata("c2", null, "t2"));
        var result = await publisher.PublishBatchAsync(new[] { msg1, msg2 }, new DispatchContext(CancellationToken.None, 1));

        result.Count.Should().Be(2);
        result[0].Success.Should().BeTrue();
        result[1].Success.Should().BeTrue();

        await channel.Received(1).BasicPublishAsync("exchange", "t1", true, Arg.Is<BasicProperties>(p => p.CorrelationId == "c1"), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<CancellationToken>());
        await channel.Received(1).BasicPublishAsync("exchange", "t2", true, Arg.Is<BasicProperties>(p => p.CorrelationId == "c2"), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishRawAsync_WhenMessageIsValid_PublishesPersistentMessageWithFullMetadata()
    {
        var channel = Substitute.For<IChannel>();
        var serializer = Substitute.For<IOutboxSerializer>();

        using var publisher = new RabbitMQBrokerPublisher(channel, serializer, "exchange");

        var msgId = Guid.NewGuid();
        var rawPayload = new byte[] { 10, 20, 30 };
        var msg = new OutboxMessage(msgId, "alias", rawPayload, "corr-fallback", "caus-fallback", Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null)
        {
            TenantId = "tenant-a",
            CompanyId = "company-b"
        };
        var meta = new OutboxMessageMetadata("corr", "caus", "type", new[] { new MetadataEntry("k", "v"), new MetadataEntry("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01") });
        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        await channel.Received(1).BasicPublishAsync("exchange", "alias", true, Arg.Is<BasicProperties>(p =>
            p.DeliveryMode == DeliveryModes.Persistent &&
            p.MessageId == msgId.ToString() &&
            p.Type == "alias" &&
            p.CorrelationId == "corr" &&
            p.Headers != null &&
            p.Headers["causation_id"] as string == "caus" &&
            p.Headers["tenant_id"] as string == "tenant-a" &&
            p.Headers["company_id"] as string == "company-b" &&
            p.Headers["k"] as string == "v" &&
            p.Headers["traceparent"] as string == "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
        ), Arg.Is<ReadOnlyMemory<byte>>(b => b.Length == 3), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishRawAsync_WhenChannelThrows_ReturnsFailAndRetry()
    {
        var channel = Substitute.For<IChannel>();
        var expectedEx = new InvalidOperationException("Broker disconnected");
        _ = channel.BasicPublishAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<BasicProperties>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromException(expectedEx));

        var serializer = Substitute.For<IOutboxSerializer>();

        using var publisher = new RabbitMQBrokerPublisher(channel, serializer, "exchange");

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", Array.Empty<byte>(), null, null, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var meta = new OutboxMessageMetadata(null, null, null);
        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
        result.Error.Should().BeSameAs(expectedEx);
    }

    [Theory]
    [InlineData(403, "ACCESS_REFUSED")]
    [InlineData(404, "NOT_FOUND")]
    [InlineData(406, "PRECONDITION_FAILED")]
    public async Task PublishRawAsync_WhenFatalAlreadyClosedException_ReturnsFailFatal(ushort replyCode, string replyText)
    {
        var channel = Substitute.For<IChannel>();
        var shutdown = new ShutdownEventArgs(ShutdownInitiator.Peer, replyCode, replyText, cause: null, cancellationToken: CancellationToken.None);
        var fatalEx = new AlreadyClosedException(shutdown);

        _ = channel.BasicPublishAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<BasicProperties>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromException(fatalEx));

        var serializer = Substitute.For<IOutboxSerializer>();
        using var publisher = new RabbitMQBrokerPublisher(channel, serializer, "exchange");

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", Array.Empty<byte>(), null, null, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var result = await publisher.PublishRawAsync(msg, default, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeFalse();
        result.Error.Should().BeSameAs(fatalEx);
    }

    [Fact]
    public async Task PublishRawAsync_WhenTransientAlreadyClosedException_ReturnsFailAndRetry()
    {
        var channel = Substitute.For<IChannel>();
        var shutdown = new ShutdownEventArgs(ShutdownInitiator.Peer, 320, "CONNECTION_FORCED", cause: null, cancellationToken: CancellationToken.None);
        var transientEx = new AlreadyClosedException(shutdown);

        _ = channel.BasicPublishAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<BasicProperties>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromException(transientEx));

        var serializer = Substitute.For<IOutboxSerializer>();
        using var publisher = new RabbitMQBrokerPublisher(channel, serializer, "exchange");

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", Array.Empty<byte>(), null, null, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var result = await publisher.PublishRawAsync(msg, default, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
        result.Error.Should().BeSameAs(transientEx);
    }

    [Fact]
    public async Task PublishRawAsync_WhenPublishReturnExceptionThrown_ReturnsFailFatal()
    {
        var channel = Substitute.For<IChannel>();
        var returnEx = (PublishReturnException)System.Runtime.CompilerServices.RuntimeHelpers.GetUninitializedObject(typeof(PublishReturnException));

        _ = channel.BasicPublishAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<BasicProperties>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromException(returnEx));

        var serializer = Substitute.For<IOutboxSerializer>();
        using var publisher = new RabbitMQBrokerPublisher(channel, serializer, "exchange");

        var msg = new OutboxMessage(Guid.NewGuid(), "unroutable.key", new byte[] { 1 }, null, null, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var result = await publisher.PublishRawAsync(msg, default, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeFalse();
        result.Error.Should().BeSameAs(returnEx);
    }

    [Fact]
    public async Task PublishRawAsync_WhenCancelledDuringShutdown_ReturnsFailAndRetryWithoutIncrementingRetryCount()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var channel = Substitute.For<IChannel>();
        var serializer = Substitute.For<IOutboxSerializer>();
        using var publisher = new RabbitMQBrokerPublisher(channel, serializer, "exchange");

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", Array.Empty<byte>(), null, null, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var result = await publisher.PublishRawAsync(msg, default, new DispatchContext(cts.Token, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
        result.IncrementRetryCount.Should().BeFalse();
        result.Error.Should().BeAssignableTo<OperationCanceledException>();
    }

    [Fact]
    public async Task PublishRawAsync_ConcurrentCalls_SerializesAccessToUnderlyingChannel()
    {
        var channel = Substitute.For<IChannel>();
        var serializer = Substitute.For<IOutboxSerializer>();

        int activeConcurrentCalls = 0;
        int maxObservedConcurrency = 0;

        async Task SimulatePublishAsync()
        {
            var current = Interlocked.Increment(ref activeConcurrentCalls);
            int snapshot;
            do
            {
                snapshot = Volatile.Read(ref maxObservedConcurrency);
                if (current <= snapshot)
                {
                    break;
                }
            }
            while (Interlocked.CompareExchange(ref maxObservedConcurrency, current, snapshot) != snapshot);

            await Task.Delay(10);
            Interlocked.Decrement(ref activeConcurrentCalls);
        }

        _ = channel.BasicPublishAsync(
                Arg.Any<string>(),
                Arg.Any<string>(),
                Arg.Any<bool>(),
                Arg.Any<BasicProperties>(),
                Arg.Any<ReadOnlyMemory<byte>>(),
                Arg.Any<CancellationToken>())
            .Returns(_ => new ValueTask(SimulatePublishAsync()));

        using var publisher = new RabbitMQBrokerPublisher(channel, serializer, "exchange");

        var tasks = Enumerable.Range(0, 12).Select(_ =>
        {
            var msg = new OutboxMessage(Guid.NewGuid(), "alias", new byte[] { 1 }, null, null, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
            return publisher.PublishRawAsync(msg, default, new DispatchContext(CancellationToken.None, 1)).AsTask();
        }).ToArray();

        var results = await Task.WhenAll(tasks);

        results.Should().OnlyContain(r => r.Success);
        maxObservedConcurrency.Should().Be(1);
    }

    [Fact]
    public async Task PublishRawAsync_WhenTenantBrokerRouterConfigured_PublishesToResolvedTenantExchange()
    {
        var channel = Substitute.For<IChannel>();
        var serializer = Substitute.For<IOutboxSerializer>();
        using var publisher = new RabbitMQBrokerPublisher(channel, serializer, "outbox.exchange");

        var router = Substitute.For<ITenantBrokerRouter>();
        router.ResolveDestination("tenant-acme", "outbox.exchange", "order.created")
            .Returns("tenant-acme.outbox.exchange");

        var msg = new OutboxMessage(
            Guid.NewGuid(),
            "order.created",
            new byte[] { 1, 2, 3 },
            "corr-1",
            null,
            Encoding.UTF8.GetBytes("{}"),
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
        await channel.Received(1).BasicPublishAsync(
            "tenant-acme.outbox.exchange",
            "order.created",
            true,
            Arg.Is<BasicProperties>(p => p.Headers != null && p.Headers["tenant_id"] as string == "tenant-acme"),
            Arg.Any<ReadOnlyMemory<byte>>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_MessageIdPrecedenceCancellationAndFatalExceptions_HandledCorrectly()
    {
        var channel = Substitute.For<IChannel>();
        var serializer = Substitute.For<IOutboxSerializer>();
        serializer.Serialize("data").Returns(new byte[] { 1 });
        using var publisher = new RabbitMQBrokerPublisher(channel, serializer, "ex");

        // 1. Metadata "MessageId" wins over "message_id"
        var meta1 = new OutboxMessageMetadata(null, null, "evt", new[]
        {
            new MetadataEntry("MessageId", "cap-id"),
            new MetadataEntry("message_id", "low-id")
        });
        (await publisher.PublishAsync(new MessageEnvelope<string>("data", meta1), new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await channel.Received(1).BasicPublishAsync("ex", "evt", true, Arg.Is<BasicProperties>(p => p.MessageId == "cap-id"), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<CancellationToken>());

        // 2. Fallback to lowercase "message_id"
        var meta2 = new OutboxMessageMetadata(null, null, "evt", new[] { new MetadataEntry("message_id", "low-id") });
        (await publisher.PublishAsync(new MessageEnvelope<string>("data", meta2), new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await channel.Received(1).BasicPublishAsync("ex", "evt", true, Arg.Is<BasicProperties>(p => p.MessageId == "low-id"), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<CancellationToken>());

        // 3. Cancellation before gate WaitAsync must not release unacquired semaphore
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        var cancelResult = await publisher.PublishAsync(new MessageEnvelope<string>("data", default), new DispatchContext(cts.Token, 1));
        cancelResult.Success.Should().BeFalse();
        cancelResult.ShouldRetry.Should().BeTrue();
        cancelResult.IncrementRetryCount.Should().BeFalse();

        // 4. BasicReturn matching active MessageId and null ReturnedMessageId produces FailFatal; mismatched MessageId ignored
        _ = channel.BasicPublishAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<BasicProperties>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                var props = ci.ArgAt<BasicProperties>(3);
                var mismatched = new BasicReturnEventArgs(312, "NO_ROUTE", "ex", "evt", new BasicProperties { MessageId = "other-id" }, ReadOnlyMemory<byte>.Empty, CancellationToken.None);
                channel.BasicReturnAsync += Raise.Event<AsyncEventHandler<BasicReturnEventArgs>>(channel, mismatched);
                var matched = new BasicReturnEventArgs(312, "NO_ROUTE", "ex", "evt", new BasicProperties { MessageId = props.MessageId }, ReadOnlyMemory<byte>.Empty, CancellationToken.None);
                channel.BasicReturnAsync += Raise.Event<AsyncEventHandler<BasicReturnEventArgs>>(channel, matched);
                return ValueTask.CompletedTask;
            });

        var returnedRes = await publisher.PublishAsync(new MessageEnvelope<string>("data", meta1), new DispatchContext(CancellationToken.None, 1));
        returnedRes.Success.Should().BeFalse();
        returnedRes.ShouldRetry.Should().BeFalse();
        returnedRes.Error!.Message.Should().Contain("cap-id").And.Contain("NO_ROUTE");

        // 5. Fatal exceptions in PublishAsync
        var returnEx = (PublishReturnException)System.Runtime.CompilerServices.RuntimeHelpers.GetUninitializedObject(typeof(PublishReturnException));
        _ = channel.BasicPublishAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<BasicProperties>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromException(returnEx));
        var rReturn = await publisher.PublishAsync(new MessageEnvelope<string>("data", default), new DispatchContext(CancellationToken.None, 1));
        rReturn.Success.Should().BeFalse();
        rReturn.ShouldRetry.Should().BeFalse();
        rReturn.Error.Should().BeSameAs(returnEx);

        var fatalClosed = new AlreadyClosedException(new ShutdownEventArgs(ShutdownInitiator.Peer, 312, "NO_ROUTE", cause: null, cancellationToken: CancellationToken.None));
        _ = channel.BasicPublishAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<BasicProperties>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromException(fatalClosed));
        var rClosed = await publisher.PublishAsync(new MessageEnvelope<string>("data", default), new DispatchContext(CancellationToken.None, 1));
        rClosed.Success.Should().BeFalse();
        rClosed.ShouldRetry.Should().BeFalse();
        rClosed.Error.Should().BeSameAs(fatalClosed);

        var fatalOpInt = new OperationInterruptedException(new ShutdownEventArgs(ShutdownInitiator.Peer, 313, "NO_CONSUMERS", cause: null, cancellationToken: CancellationToken.None));
        _ = channel.BasicPublishAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<BasicProperties>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromException(fatalOpInt));
        var rOpInt = await publisher.PublishAsync(new MessageEnvelope<string>("data", default), new DispatchContext(CancellationToken.None, 1));
        rOpInt.Success.Should().BeFalse();
        rOpInt.ShouldRetry.Should().BeFalse();
        rOpInt.Error.Should().BeSameAs(fatalOpInt);

        var authEx = new AuthenticationFailureException("bad creds");
        _ = channel.BasicPublishAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<BasicProperties>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromException(authEx));
        var rAuth = await publisher.PublishAsync(new MessageEnvelope<string>("data", default), new DispatchContext(CancellationToken.None, 1));
        rAuth.Success.Should().BeFalse();
        rAuth.ShouldRetry.Should().BeFalse();
        rAuth.Error.Should().BeSameAs(authEx);

        var wireEx = new WireFormattingException("bad frame");
        _ = channel.BasicPublishAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<BasicProperties>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromException(wireEx));
        var rWire = await publisher.PublishAsync(new MessageEnvelope<string>("data", default), new DispatchContext(CancellationToken.None, 1));
        rWire.Success.Should().BeFalse();
        rWire.ShouldRetry.Should().BeFalse();
        rWire.Error.Should().BeSameAs(wireEx);
    }

    [Fact]
    public async Task PublishRawAsync_MetadataFallbacksBasicReturnFatalCodesAndDispose_HandledCorrectly()
    {
        var channel = Substitute.For<IChannel>();
        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new RabbitMQBrokerPublisher(channel, serializer, "ex");

        // 1. Message fallbacks when metadata is null + null MessageType
        var msg = new OutboxMessage(Guid.NewGuid(), null!, new byte[] { 1 }, "msg-corr", "msg-caus", ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null)
        {
            TenantId = "msg-t",
            CompanyId = "msg-c"
        };
        (await publisher.PublishRawAsync(msg, default, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await channel.Received(1).BasicPublishAsync("ex", string.Empty, true, Arg.Is<BasicProperties>(p =>
            p.CorrelationId == "msg-corr" &&
            p.Headers!["causation_id"] as string == "msg-caus" &&
            p.Headers["tenant_id"] as string == "msg-t" &&
            p.Headers["company_id"] as string == "msg-c"), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<CancellationToken>());

        // 1b. Metadata overrides message TenantId and CompanyId
        var metaOverride = new OutboxMessageMetadata("meta-corr", "meta-caus", null, tenantId: "meta-t", companyId: "meta-c");
        (await publisher.PublishRawAsync(msg, metaOverride, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await channel.Received(1).BasicPublishAsync("ex", string.Empty, true, Arg.Is<BasicProperties>(p =>
            p.Headers!["tenant_id"] as string == "meta-t" &&
            p.Headers["company_id"] as string == "meta-c"), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<CancellationToken>());

        // 2. BasicReturn with null BasicProperties during PublishRawAsync returns FailFatal
        _ = channel.BasicPublishAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<BasicProperties>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                var nullPropsReturn = new BasicReturnEventArgs(313, "NO_CONSUMERS", "ex", "evt", null!, ReadOnlyMemory<byte>.Empty, CancellationToken.None);
                channel.BasicReturnAsync += Raise.Event<AsyncEventHandler<BasicReturnEventArgs>>(channel, nullPropsReturn);
                return ValueTask.CompletedTask;
            });
        var rawReturn = await publisher.PublishRawAsync(msg, default, new DispatchContext(CancellationToken.None, 1));
        rawReturn.Success.Should().BeFalse();
        rawReturn.ShouldRetry.Should().BeFalse();

        // 3. Fatal OperationInterruptedException, AuthenticationFailureException, WireFormattingException in PublishRawAsync
        foreach (Exception fatalEx in new Exception[]
        {
            new OperationInterruptedException(new ShutdownEventArgs(ShutdownInitiator.Peer, 504, "CHANNEL_ERROR", cause: null, cancellationToken: CancellationToken.None)),
            new AuthenticationFailureException("auth"),
            new WireFormattingException("wire")
        })
        {
            _ = channel.BasicPublishAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<BasicProperties>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<CancellationToken>())
                .Returns(ValueTask.FromException(fatalEx));
            var rFatal = await publisher.PublishRawAsync(msg, default, new DispatchContext(CancellationToken.None, 1));
            rFatal.Success.Should().BeFalse();
            rFatal.ShouldRetry.Should().BeFalse();
            rFatal.Error.Should().BeSameAs(fatalEx);
        }

        // 4. Transient OperationInterruptedException retries
        var transientOp = new OperationInterruptedException(new ShutdownEventArgs(ShutdownInitiator.Peer, 320, "CONNECTION_FORCED", cause: null, cancellationToken: CancellationToken.None));
        _ = channel.BasicPublishAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<BasicProperties>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromException(transientOp));
        var rTransient = await publisher.PublishRawAsync(msg, default, new DispatchContext(CancellationToken.None, 1));
        rTransient.Success.Should().BeFalse();
        rTransient.ShouldRetry.Should().BeTrue();
        rTransient.Error.Should().BeSameAs(transientOp);

        // 5. Dispose unsubscribes BasicReturnAsync on FIRST call and is idempotent on second call
        publisher.Dispose();
        channel.Received(1).BasicReturnAsync -= Arg.Any<AsyncEventHandler<BasicReturnEventArgs>>();
        publisher.Dispose();
        channel.Received(1).BasicReturnAsync -= Arg.Any<AsyncEventHandler<BasicReturnEventArgs>>();
    }
}
