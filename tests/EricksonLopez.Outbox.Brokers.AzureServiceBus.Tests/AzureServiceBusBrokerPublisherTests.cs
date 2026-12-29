// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using Azure.Messaging.ServiceBus;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Brokers.AzureServiceBus;
using EricksonLopez.Outbox.MultiTenancy;
using EricksonLopez.Outbox.Serialization;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Brokers;

public class AzureServiceBusBrokerPublisherTests
{
    [Fact]
    public void Constructor_NullGuards()
    {
        var sender = Substitute.For<ServiceBusSender>();
        var serializer = Substitute.For<IOutboxSerializer>();

        Action act1 = () => { _ = new AzureServiceBusBrokerPublisher(null!, serializer); };
        act1.Should().Throw<ArgumentNullException>().WithParameterName("sender");

        Action act2 = () => { _ = new AzureServiceBusBrokerPublisher(sender, null!); };
        act2.Should().Throw<ArgumentNullException>().WithParameterName("serializer");
    }

    [Fact]
    public void BrokerSystemName_And_ITypedBrokerPublisher_AreImplemented()
    {
        var sender = Substitute.For<ServiceBusSender>();
        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new AzureServiceBusBrokerPublisher(sender, serializer);

        ((IBrokerPublisher)publisher).BrokerSystemName.Should().Be("azure_service_bus");
        publisher.Should().BeAssignableTo<ITypedBrokerPublisher>();
    }

    [Fact]
    public async Task PublishBatchAsync_WhenBatchIsFull_ReturnsFailFatal()
    {
        var sender = Substitute.For<ServiceBusSender>();
        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new AzureServiceBusBrokerPublisher(sender, serializer);

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata("corr", "caus", "type1"));
        var batch = ServiceBusModelFactory.ServiceBusMessageBatch(
            batchSizeBytes: 1024,
            batchMessageStore: new List<ServiceBusMessage>(),
            tryAddCallback: _ => false);
        sender.CreateMessageBatchAsync(Arg.Any<CancellationToken>()).Returns(batch);

        var result = await publisher.PublishBatchAsync(new[] { msg }, new DispatchContext(CancellationToken.None, 1));

        result.Should().HaveCount(1);
        result[0].Success.Should().BeFalse();
        result[0].ShouldRetry.Should().BeFalse();
        result[0].Error.Should().BeOfType<InvalidOperationException>().Which.Message.Should().Contain("Message batch is too large");
    }

    [Fact]
    public async Task PublishRawAsync_WhenNonTransientException_ReturnsFailFatal()
    {
        var sender = Substitute.For<ServiceBusSender>();
        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new AzureServiceBusBrokerPublisher(sender, serializer);

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", Array.Empty<byte>(), null, null, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var meta = new OutboxMessageMetadata(null, null, null);
        sender.SendMessageAsync(Arg.Any<ServiceBusMessage>(), Arg.Any<CancellationToken>()).ThrowsAsync(new InvalidOperationException("General error"));

        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeFalse();
        result.Error.Should().BeOfType<InvalidOperationException>();
    }

    [Fact]
    public async Task PublishRawAsync_WhenNonTransientServiceBusException_ReturnsFailFatal()
    {
        var sender = Substitute.For<ServiceBusSender>();
        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new AzureServiceBusBrokerPublisher(sender, serializer);

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", new byte[] { 1, 2 }, null, null, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var fatalEx = new ServiceBusException("Message too big", ServiceBusFailureReason.MessageSizeExceeded);
        sender.SendMessageAsync(Arg.Any<ServiceBusMessage>(), Arg.Any<CancellationToken>()).ThrowsAsync(fatalEx);

        var result = await publisher.PublishRawAsync(msg, default, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeFalse();
        result.Error.Should().BeSameAs(fatalEx);
    }

    [Fact]
    public async Task PublishRawAsync_WhenCancelledDuringShutdown_ReturnsFailAndRetryWithoutIncrementingRetryCount()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var sender = Substitute.For<ServiceBusSender>();
        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new AzureServiceBusBrokerPublisher(sender, serializer);

        sender.SendMessageAsync(Arg.Any<ServiceBusMessage>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new TaskCanceledException("SIGTERM"));

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", new byte[] { 1 }, null, null, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var result = await publisher.PublishRawAsync(msg, default, new DispatchContext(cts.Token, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
        result.IncrementRetryCount.Should().BeFalse();
    }

    [Fact]
    public async Task PublishAsync_Should_Succeed()
    {
        var sender = Substitute.For<ServiceBusSender>();
        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new AzureServiceBusBrokerPublisher(sender, serializer);

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata("corr", "caus", "type1", new[] { new MetadataEntry("k", "v") }));
        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        await sender.Received(1).SendMessageAsync(Arg.Is<ServiceBusMessage>(m =>
            m.Subject == "type1" &&
            m.CorrelationId == "corr" &&
            m.ApplicationProperties.ContainsKey("MessageType") && m.ApplicationProperties["MessageType"].ToString() == "type1" &&
            m.ApplicationProperties.ContainsKey("k") && m.ApplicationProperties["k"].ToString() == "v"
        ), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_Should_Fail_And_Retry_On_Transient()
    {
        var sender = Substitute.For<ServiceBusSender>();
        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new AzureServiceBusBrokerPublisher(sender, serializer);

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, null));
        sender.SendMessageAsync(Arg.Any<ServiceBusMessage>(), Arg.Any<CancellationToken>()).ThrowsAsync(new ServiceBusException("transient", ServiceBusFailureReason.ServiceBusy));

        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
    }

    [Fact]
    public async Task PublishAsync_Should_Fail_Fatal_On_NonTransient()
    {
        var sender = Substitute.For<ServiceBusSender>();
        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new AzureServiceBusBrokerPublisher(sender, serializer);

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, null));
        sender.SendMessageAsync(Arg.Any<ServiceBusMessage>(), Arg.Any<CancellationToken>()).ThrowsAsync(new ServiceBusException("fatal", ServiceBusFailureReason.MessageSizeExceeded));

        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeFalse();
        result.Error.Should().BeOfType<ServiceBusException>().Which.Reason.Should().Be(ServiceBusFailureReason.MessageSizeExceeded);
    }

    [Fact]
    public async Task PublishBatchAsync_Should_Succeed()
    {
        var sender = Substitute.For<ServiceBusSender>();
        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new AzureServiceBusBrokerPublisher(sender, serializer);

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata("corr", "caus", "type1", new[] { new MetadataEntry("k", "v") }));
        var backingList = new List<ServiceBusMessage>();
        var batch = ServiceBusModelFactory.ServiceBusMessageBatch(1024, backingList);
        sender.CreateMessageBatchAsync(Arg.Any<CancellationToken>()).Returns(batch);

        var result = await publisher.PublishBatchAsync(new[] { msg }, new DispatchContext(CancellationToken.None, 1));

        result.Count.Should().Be(1);
        result[0].Success.Should().BeTrue();

        backingList.Should().HaveCount(1);
        backingList[0].CorrelationId.Should().Be("corr");
        backingList[0].ApplicationProperties["CausationId"].Should().Be("caus");
        backingList[0].ApplicationProperties["MessageType"].Should().Be("type1");
        backingList[0].ApplicationProperties["k"].Should().Be("v");

        await sender.Received(1).SendMessagesAsync(batch, Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishBatchAsync_Should_Fail_And_Retry_On_Transient()
    {
        var sender = Substitute.For<ServiceBusSender>();
        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new AzureServiceBusBrokerPublisher(sender, serializer);

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, null));
        var batch = ServiceBusModelFactory.ServiceBusMessageBatch(1024, new List<ServiceBusMessage>());
        sender.CreateMessageBatchAsync(Arg.Any<CancellationToken>()).Returns(batch);

        sender.SendMessagesAsync(Arg.Any<ServiceBusMessageBatch>(), Arg.Any<CancellationToken>()).ThrowsAsync(new ServiceBusException("transient", ServiceBusFailureReason.ServiceBusy));

        var result = await publisher.PublishBatchAsync(new[] { msg }, new DispatchContext(CancellationToken.None, 1));

        result.Count.Should().Be(1);
        result[0].Success.Should().BeFalse();
        result[0].ShouldRetry.Should().BeTrue();
    }

    [Fact]
    public async Task PublishBatchAsync_Should_Fail_Fatal_On_NonTransient()
    {
        var sender = Substitute.For<ServiceBusSender>();
        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new AzureServiceBusBrokerPublisher(sender, serializer);

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, null));
        var batch = ServiceBusModelFactory.ServiceBusMessageBatch(1024, new List<ServiceBusMessage>());
        sender.CreateMessageBatchAsync(Arg.Any<CancellationToken>()).Returns(batch);

        sender.SendMessagesAsync(Arg.Any<ServiceBusMessageBatch>(), Arg.Any<CancellationToken>()).ThrowsAsync(new ServiceBusException("fatal", ServiceBusFailureReason.MessageSizeExceeded));

        var result = await publisher.PublishBatchAsync(new[] { msg }, new DispatchContext(CancellationToken.None, 1));

        result.Count.Should().Be(1);
        result[0].Success.Should().BeFalse();
        result[0].ShouldRetry.Should().BeFalse();
    }

    [Fact]
    public async Task PublishRawAsync_Should_Succeed_WithDeterministicMessageIdSessionIdTenantAndZeroCopyMemory()
    {
        var sender = Substitute.For<ServiceBusSender>();
        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new AzureServiceBusBrokerPublisher(sender, serializer);

        ServiceBusMessage? captured = null;
        sender.SendMessageAsync(Arg.Any<ServiceBusMessage>(), Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                captured = ci.ArgAt<ServiceBusMessage>(0);
                return Task.CompletedTask;
            });

        var backingBuffer = new byte[] { 99, 10, 20, 30, 99 };
        var slicedPayload = new ReadOnlyMemory<byte>(backingBuffer, 1, 3);
        var msgId = Guid.NewGuid();
        var msg = new OutboxMessage(msgId, "alias", slicedPayload, null, null, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null)
        {
            TenantId = "tenant-01",
            CompanyId = "company-02"
        };
        var meta = new OutboxMessageMetadata("corr", "caus", "type1", new[]
        {
            new MetadataEntry("k", "v"),
            new MetadataEntry("SessionId", "session-order-42")
        });
        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        captured.Should().NotBeNull();
        captured!.MessageId.Should().Be(msgId.ToString());
        captured.SessionId.Should().Be("session-order-42");
        captured.CorrelationId.Should().Be("corr");
        captured.Subject.Should().Be("alias");
        captured.ApplicationProperties["MessageType"].Should().Be("alias");
        captured.ApplicationProperties["CausationId"].Should().Be("caus");
        captured.ApplicationProperties["TenantId"].Should().Be("tenant-01");
        captured.ApplicationProperties["CompanyId"].Should().Be("company-02");
        captured.ApplicationProperties["k"].Should().Be("v");

        // Verify BinaryData wraps the exact ReadOnlyMemory slice without copying into a new array
        MemoryMarshal.TryGetArray(captured.Body.ToMemory(), out var segment).Should().BeTrue();
        segment.Array.Should().BeSameAs(backingBuffer);
        segment.Offset.Should().Be(1);
        segment.Count.Should().Be(3);
    }

    [Fact]
    public async Task PublishRawAsync_Should_Fail_And_Retry_On_Transient()
    {
        var sender = Substitute.For<ServiceBusSender>();
        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new AzureServiceBusBrokerPublisher(sender, serializer);

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", Array.Empty<byte>(), null, null, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var meta = new OutboxMessageMetadata(null, null, null);
        sender.SendMessageAsync(Arg.Any<ServiceBusMessage>(), Arg.Any<CancellationToken>()).ThrowsAsync(new ServiceBusException("transient", ServiceBusFailureReason.ServiceBusy));

        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
    }

    [Fact]
    public async Task PublishRawAsync_WhenTenantBrokerRouterConfiguredWithServiceBusClient_RoutesAndCachesTenantSender()
    {
        var client = Substitute.For<ServiceBusClient>();
        var tenantSender = Substitute.For<ServiceBusSender>();
        var serializer = Substitute.For<IOutboxSerializer>();
        client.CreateSender("tenant-acme.orders-topic").Returns(tenantSender);

        await using var publisher = new AzureServiceBusBrokerPublisher(client, "orders-topic", serializer);

        var router = Substitute.For<ITenantBrokerRouter>();
        router.ResolveDestination("tenant-acme", "orders-topic", "order.created")
            .Returns("tenant-acme.orders-topic");

        var msg = new OutboxMessage(
            Guid.NewGuid(),
            "order.created",
            new byte[] { 10, 20 },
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

        var context = new DispatchContext(CancellationToken.None, 1, router);
        var result1 = await publisher.PublishRawAsync(msg, new OutboxMessageMetadata("corr-1", null, "order.created"), context);
        var result2 = await publisher.PublishRawAsync(msg, new OutboxMessageMetadata("corr-1", null, "order.created"), context);

        result1.Success.Should().BeTrue();
        result2.Success.Should().BeTrue();
        client.Received(1).CreateSender("tenant-acme.orders-topic");
        await tenantSender.Received(2).SendMessageAsync(
            Arg.Is<ServiceBusMessage>(m => m.ApplicationProperties["TenantId"].ToString() == "tenant-acme"),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Constructor_SenderAndClientWhitespaceAndNullGuards_ThrowAndSetBaseDestination()
    {
        var serializer = Substitute.For<IOutboxSerializer>();
        var client = Substitute.For<ServiceBusClient>();

        Action nullClient = () => _ = new AzureServiceBusBrokerPublisher((ServiceBusClient)null!, "orders", serializer);
        nullClient.Should().Throw<ArgumentNullException>().WithParameterName("client");

        Action wsQueue = () => _ = new AzureServiceBusBrokerPublisher(client, "   ", serializer);
        wsQueue.Should().Throw<ArgumentException>().WithParameterName("queueOrTopicName");

        Action nullSer = () => _ = new AzureServiceBusBrokerPublisher(client, "orders", null!);
        nullSer.Should().Throw<ArgumentNullException>().WithParameterName("serializer");

        // Sender EntityPath sets base destination; whitespace becomes empty
        var senderNamed = Substitute.For<ServiceBusSender>();
        senderNamed.EntityPath.Returns("orders-topic");
        var pubNamed = new AzureServiceBusBrokerPublisher(senderNamed, serializer);
        var router1 = Substitute.For<ITenantBrokerRouter>();
        router1.ResolveDestination(null, "orders-topic", "evt").Returns("orders-topic");
        (await pubNamed.PublishAsync(new MessageEnvelope<string>("a", new OutboxMessageMetadata(null, null, "evt")), new DispatchContext(CancellationToken.None, 1, router1))).Success.Should().BeTrue();
        router1.Received(1).ResolveDestination(null, "orders-topic", "evt");

        var senderBlank = Substitute.For<ServiceBusSender>();
        senderBlank.EntityPath.Returns("   ");
        var pubBlank = new AzureServiceBusBrokerPublisher(senderBlank, serializer);
        var router2 = Substitute.For<ITenantBrokerRouter>();
        router2.ResolveDestination(null, string.Empty, "evt").Returns(string.Empty);
        (await pubBlank.PublishAsync(new MessageEnvelope<string>("a", new OutboxMessageMetadata(null, null, "evt")), new DispatchContext(CancellationToken.None, 1, router2))).Success.Should().BeTrue();
        router2.Received(1).ResolveDestination(null, string.Empty, "evt");

        // DisposeAsync on fixed sender returns cleanly without NRE
        await pubNamed.DisposeAsync();
    }

    [Fact]
    public async Task PublishAsync_And_PublishBatchAsync_MetadataRoutingEmptyBatchCancellationAndDispose_HandledCorrectly()
    {
        var client = Substitute.For<ServiceBusClient>();
        var senderDefault = Substitute.For<ServiceBusSender>();
        var senderT1 = Substitute.For<ServiceBusSender>();
        client.CreateSender("default-q").Returns(senderDefault);
        client.CreateSender("t1-q").Returns(senderT1);

        var serializer = Substitute.For<IOutboxSerializer>();
        serializer.Serialize("p").Returns(new byte[] { 1, 2 });
        var publisher = new AzureServiceBusBrokerPublisher(client, "default-q", serializer);

        var router = Substitute.For<ITenantBrokerRouter>();
        router.ResolveDestination("t1", "default-q", "order.created").Returns("t1-q");
        router.ResolveDestination("t2", "default-q", "order.blank").Returns("   ");

        // MessageId/SessionId/TenantId/CompanyId precedence & null/empty exclusion
        var entries1 = new[] { new MetadataEntry("MessageId", "mid-upper"), new MetadataEntry("message_id", "mid-lower"), new MetadataEntry("SessionId", "sess-explicit") };
        var m1 = new MessageEnvelope<string>("p", new OutboxMessageMetadata("corr-1", "caus-1", "order.created", tenantId: "t1", companyId: "c1", entries: entries1));
        (await publisher.PublishAsync(m1, new DispatchContext(CancellationToken.None, 1, router))).Success.Should().BeTrue();

        await senderT1.Received(1).SendMessageAsync(Arg.Is<ServiceBusMessage>(m =>
            m.MessageId == "mid-upper" &&
            m.SessionId == "sess-explicit" &&
            m.CorrelationId == "corr-1" &&
            (string)m.ApplicationProperties["TenantId"] == "t1" &&
            (string)m.ApplicationProperties["CompanyId"] == "c1"), Arg.Any<CancellationToken>());

        // Blank routed destination falls back to _baseDestination; lowercase message_id used; null/empty TenantId/CompanyId skipped
        var m2 = new MessageEnvelope<string>("p", new OutboxMessageMetadata(null, null, "order.blank", tenantId: "t2", companyId: "", entries: new[] { new MetadataEntry("message_id", "mid-only-lower") }));
        (await publisher.PublishAsync(m2, new DispatchContext(CancellationToken.None, 1, router))).Success.Should().BeTrue();
        await senderDefault.Received(1).SendMessageAsync(Arg.Is<ServiceBusMessage>(m =>
            m.MessageId == "mid-only-lower" &&
            m.SessionId == null &&
            !m.ApplicationProperties.ContainsKey("CompanyId")), Arg.Any<CancellationToken>());

        var m3 = new MessageEnvelope<string>("p", new OutboxMessageMetadata("corr-fallback", null, "order.blank", tenantId: null, companyId: null));
        (await publisher.PublishAsync(m3, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await senderDefault.Received(1).SendMessageAsync(Arg.Is<ServiceBusMessage>(m =>
            m.MessageId == null &&
            m.SessionId == "corr-fallback" &&
            !m.ApplicationProperties.ContainsKey("TenantId") &&
            !m.ApplicationProperties.ContainsKey("CompanyId")), Arg.Any<CancellationToken>());

        // Empty batch & null batch
        Func<Task> nullBatch = async () => await publisher.PublishBatchAsync<string>(null!, new DispatchContext(CancellationToken.None, 1));
        await nullBatch.Should().ThrowExactlyAsync<ArgumentNullException>().WithParameterName("messages");
        var emptyBatch = await publisher.PublishBatchAsync(Array.Empty<MessageEnvelope<string>>(), new DispatchContext(CancellationToken.None, 1));
        emptyBatch.Should().BeEmpty();

        // Batch routing passes MessageType and handles cancellation without retry increment
        var t1Batch = ServiceBusModelFactory.ServiceBusMessageBatch(
            batchSizeBytes: 1024,
            batchMessageStore: new List<ServiceBusMessage>(),
            tryAddCallback: _ => true);
        senderT1.CreateMessageBatchAsync(Arg.Any<CancellationToken>()).Returns(t1Batch);
        var batchResult = await publisher.PublishBatchAsync(new[] { m1 }, new DispatchContext(CancellationToken.None, 1, router));
        batchResult.Should().ContainSingle(r => r.Success);
        router.Received(2).ResolveDestination("t1", "default-q", "order.created");

        using var cts = new CancellationTokenSource();
        cts.Cancel();
        senderDefault.SendMessageAsync(Arg.Any<ServiceBusMessage>(), Arg.Any<CancellationToken>()).ThrowsAsync(new OperationCanceledException(cts.Token));
        var cancelSingle = await publisher.PublishAsync(m3, new DispatchContext(cts.Token, 1));
        cancelSingle.ShouldRetry.Should().BeTrue();
        cancelSingle.IncrementRetryCount.Should().BeFalse();

        senderDefault.CreateMessageBatchAsync(Arg.Any<CancellationToken>()).ThrowsAsync(new OperationCanceledException(cts.Token));
        var cancelBatch = await publisher.PublishBatchAsync(new[] { m3 }, new DispatchContext(cts.Token, 1));
        cancelBatch.Should().ContainSingle(r => r.ShouldRetry && !r.IncrementRetryCount);

        // DisposeAsync disposes all cached senders
        await publisher.DisposeAsync();
        await senderDefault.Received(1).DisposeAsync();
        await senderT1.Received(1).DisposeAsync();
    }

    [Fact]
    public async Task PublishRawAsync_PrecedenceAndFixedSenderMisroute_HandledCorrectly()
    {
        var sender = Substitute.For<ServiceBusSender>();
        sender.EntityPath.Returns("base-q");
        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new AzureServiceBusBrokerPublisher(sender, serializer);

        var msgBoth = new OutboxMessage(Guid.NewGuid(), "evt", new byte[] { 1 }, "msg-corr", "msg-caus", ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null)
        {
            TenantId = "msg-t",
            CompanyId = "msg-c"
        };
        var metaWins = new OutboxMessageMetadata("meta-corr", "meta-caus", null, tenantId: "meta-t", companyId: "meta-c");
        (await publisher.PublishRawAsync(msgBoth, metaWins, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await sender.Received(1).SendMessageAsync(Arg.Is<ServiceBusMessage>(m =>
            m.CorrelationId == "meta-corr" &&
            (string)m.ApplicationProperties["CausationId"] == "meta-caus" &&
            (string)m.ApplicationProperties["TenantId"] == "meta-t" &&
            (string)m.ApplicationProperties["CompanyId"] == "meta-c"), Arg.Any<CancellationToken>());

        // Message fallback when metadata fields are null; MessageType null passes empty string
        var msgNullType = msgBoth with { MessageType = null! };
        var router = Substitute.For<ITenantBrokerRouter>();
        router.ResolveDestination("msg-t", "base-q", string.Empty).Returns("base-q");
        (await publisher.PublishRawAsync(msgNullType, default, new DispatchContext(CancellationToken.None, 1, router))).Success.Should().BeTrue();
        router.Received(1).ResolveDestination("msg-t", "base-q", string.Empty);
        await sender.Received(1).SendMessageAsync(Arg.Is<ServiceBusMessage>(m =>
            m.CorrelationId == "msg-corr" &&
            (string)m.ApplicationProperties["CausationId"] == "msg-caus" &&
            (string)m.ApplicationProperties["TenantId"] == "msg-t" &&
            (string)m.ApplicationProperties["CompanyId"] == "msg-c"), Arg.Any<CancellationToken>());

        // Fixed sender misrouted to another destination returns FailFatal with destination name
        var badRouter = Substitute.For<ITenantBrokerRouter>();
        badRouter.ResolveDestination(null, "base-q", "evt").Returns("other-q");
        var misrouted = await publisher.PublishAsync(new MessageEnvelope<string>("a", new OutboxMessageMetadata(null, null, "evt")), new DispatchContext(CancellationToken.None, 1, badRouter));
        misrouted.Success.Should().BeFalse();
        misrouted.ShouldRetry.Should().BeFalse();
        misrouted.Error.Should().BeOfType<InvalidOperationException>().Which.Message.Should().Contain("other-q");
    }
}
