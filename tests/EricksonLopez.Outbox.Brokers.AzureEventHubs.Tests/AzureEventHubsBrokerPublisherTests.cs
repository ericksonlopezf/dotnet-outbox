// Copyright © Erickson Lopez. MIT License.
#pragma warning disable CA2012 // NSubstitute generates ValueTasks that aren't awaited in Returns()
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Producer;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Brokers.AzureEventHubs;
using EricksonLopez.Outbox.MultiTenancy;
using EricksonLopez.Outbox.Serialization;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Brokers.AzureEventHubs;

public class AzureEventHubsBrokerPublisherTests
{
    private readonly IOutboxSerializer _serializer = Substitute.For<IOutboxSerializer>();

    [Fact]
    public void Constructor_With_Null_Producer_Throws_ArgumentNullException()
    {
        var act = () => new AzureEventHubsBrokerPublisher(null!, _serializer);
        act.Should().Throw<ArgumentNullException>().WithParameterName("producerClient");
    }

    [Fact]
    public void BrokerSystemName_Should_Return_azure_event_hubs()
    {
        var publisher = (IBrokerPublisher)new AzureEventHubsBrokerPublisher(
            Substitute.For<EventHubProducerClient>(), _serializer);

        publisher.BrokerSystemName.Should().Be("azure_event_hubs");
    }

    [Fact]
    public async Task PublishAsync_WhenSerializerIsNull_ReturnsFailFatal()
    {
        var client = Substitute.For<EventHubProducerClient>();
        var publisher = new AzureEventHubsBrokerPublisher(client, serializer: null);

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata("corr", "caus", "type"));
        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeFalse();
        result.Error.Should().BeOfType<InvalidOperationException>().Which.Message.Should().Contain("No IOutboxSerializer was provided");
    }

    [Fact]
    public async Task PublishAsync_WhenValid_SendsEventDataWithPropertiesAndPartitionKey()
    {
        var client = Substitute.For<EventHubProducerClient>();
        _serializer.Serialize("data").Returns(new byte[] { 1, 2, 3 });
        var publisher = new AzureEventHubsBrokerPublisher(client, _serializer);

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata("corr-1", "caus-1", "OrderCreated", new[] { new MetadataEntry("k", "v") }));
        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        await client.Received(1).SendAsync(
            Arg.Is<IEnumerable<EventData>>(events =>
                events != null &&
                events.First().CorrelationId == "corr-1" &&
                events.First().Properties["CorrelationId"].ToString() == "corr-1" &&
                events.First().Properties["CausationId"].ToString() == "caus-1" &&
                events.First().Properties["MessageType"].ToString() == "OrderCreated" &&
                events.First().Properties["k"].ToString() == "v"),
            Arg.Is<SendEventOptions>(opts => opts.PartitionKey == "corr-1"),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_WhenTransientEventHubsException_ReturnsFailAndRetry()
    {
        var client = Substitute.For<EventHubProducerClient>();
        _serializer.Serialize("data").Returns(new byte[] { 1 });
        var publisher = new AzureEventHubsBrokerPublisher(client, _serializer);

        var ex = new EventHubsException(isTransient: true, "eventhub-name", "Server busy", EventHubsException.FailureReason.ServiceBusy);
        client.SendAsync(Arg.Any<IEnumerable<EventData>>(), Arg.Any<SendEventOptions>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(ex);

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata("corr", "caus", "type"));
        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
        result.Error.Should().BeSameAs(ex);
    }

    [Fact]
    public async Task PublishAsync_WhenNonTransientException_ReturnsFailFatal()
    {
        var client = Substitute.For<EventHubProducerClient>();
        _serializer.Serialize("data").Returns(new byte[] { 1 });
        var publisher = new AzureEventHubsBrokerPublisher(client, _serializer);

        var ex = new EventHubsException(isTransient: false, "eventhub-name", "Quota exceeded", EventHubsException.FailureReason.MessageSizeExceeded);
        client.SendAsync(Arg.Any<IEnumerable<EventData>>(), Arg.Any<SendEventOptions>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(ex);

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata("corr", "caus", "type"));
        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeFalse();
        result.Error.Should().BeSameAs(ex);
    }

    [Fact]
    public async Task PublishBatchAsync_PublishesAllMessages()
    {
        var client = Substitute.For<EventHubProducerClient>();
        _serializer.Serialize(Arg.Any<string>()).Returns(new byte[] { 1 });
        var publisher = new AzureEventHubsBrokerPublisher(client, _serializer);

        var msg1 = new MessageEnvelope<string>("data1", new OutboxMessageMetadata("c1", "ca1", "type1"));
        var msg2 = new MessageEnvelope<string>("data2", new OutboxMessageMetadata("c2", "ca2", "type2"));

        var results = await publisher.PublishBatchAsync(new[] { msg1, msg2 }, new DispatchContext(CancellationToken.None, 1));

        results.Should().HaveCount(2);
        results[0].Success.Should().BeTrue();
        results[1].Success.Should().BeTrue();

        await client.Received(2).SendAsync(Arg.Any<IEnumerable<EventData>>(), Arg.Any<SendEventOptions>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishBatchAsync_WhenCreateBatchConfigured_PacksIntoEventDataBatchAndSplitsOnFrameLimit()
    {
        var client = Substitute.For<EventHubProducerClient>();
        _serializer.Serialize(Arg.Any<string>()).Returns(new byte[] { 1, 2, 3 });
        var publisher = new AzureEventHubsBrokerPublisher(client, _serializer);

        var createdStores = new List<List<EventData>>();
        client.CreateBatchAsync(Arg.Any<CreateBatchOptions>(), Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                var opts = ci.ArgAt<CreateBatchOptions>(0);
                var store = new List<EventData>();
                createdStores.Add(store);
                var batch = EventHubsModelFactory.EventDataBatch(
                    batchSizeBytes: 1024,
                    batchEventStore: store,
                    batchOptions: opts,
                    tryAddCallback: _ => store.Count < 2);
                return new ValueTask<EventDataBatch>(batch);
            });

        var msg1 = new MessageEnvelope<string>("d1", new OutboxMessageMetadata("stream-1", "ca1", "OrderCreated"));
        var msg2 = new MessageEnvelope<string>("d2", new OutboxMessageMetadata("stream-1", "ca2", "OrderPaid"));
        var msg3 = new MessageEnvelope<string>("d3", new OutboxMessageMetadata("stream-1", "ca3", "OrderShipped"));

        var results = await publisher.PublishBatchAsync(new[] { msg1, msg2, msg3 }, new DispatchContext(CancellationToken.None, 1));

        results.Should().HaveCount(3);
        results.Should().OnlyContain(r => r.Success);
        createdStores.Should().HaveCount(2);
        createdStores[0].Should().HaveCount(2);
        createdStores[1].Should().HaveCount(1);
        await client.Received(2).SendAsync(Arg.Any<EventDataBatch>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishBatchAsync_WhenSingleEventExceedsEmptyBatchFrameSize_ReturnsFailFatalForOversizedEvent()
    {
        var client = Substitute.For<EventHubProducerClient>();
        _serializer.Serialize(Arg.Any<string>()).Returns(new byte[] { 1, 2, 3 });
        var publisher = new AzureEventHubsBrokerPublisher(client, _serializer);

        client.CreateBatchAsync(Arg.Any<CreateBatchOptions>(), Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                var opts = ci.ArgAt<CreateBatchOptions>(0);
                var store = new List<EventData>();
                var batch = EventHubsModelFactory.EventDataBatch(
                    batchSizeBytes: 16,
                    batchEventStore: store,
                    batchOptions: opts,
                    tryAddCallback: _ => false);
                return new ValueTask<EventDataBatch>(batch);
            });

        var msg = new MessageEnvelope<string>("huge", new OutboxMessageMetadata("stream-1", "ca1", "OrderCreated"));
        var results = await publisher.PublishBatchAsync(new[] { msg }, new DispatchContext(CancellationToken.None, 1));

        results.Should().HaveCount(1);
        results[0].Success.Should().BeFalse();
        results[0].ShouldRetry.Should().BeFalse();
    }

    [Fact]
    public async Task PublishRawAsync_Should_Return_DispatchResult_With_MessageId_And_CorrelationId_PartitionKey()
    {
        var client = Substitute.For<EventHubProducerClient>();
        var publisher = new AzureEventHubsBrokerPublisher(client, _serializer);

        var msgId = Guid.NewGuid();
        var payload = Encoding.UTF8.GetBytes("{\"test\":\"data\"}");
        var message = new OutboxMessage(
            msgId,
            "OrderCreated",
            payload,
            "corr-123",
            "caus-456",
            ReadOnlyMemory<byte>.Empty,
            DateTimeOffset.UtcNow,
            null,
            null,
            OutboxMessageStatus.Pending,
            0,
            null)
        {
            TenantId = "tenant-01",
            CompanyId = "company-02"
        };

        var metadata = new OutboxMessageMetadata(
            "corr-123",
            "caus-456",
            "OrderCreated",
            new[] { new MetadataEntry("k", "v") });

        var context = new DispatchContext(CancellationToken.None, 1);

        var result = await publisher.PublishRawAsync(message, metadata, context);
        result.Success.Should().BeTrue();

        await client.Received(1).SendAsync(
            Arg.Is<IEnumerable<EventData>>(events =>
                events != null &&
                events.First().MessageId == msgId.ToString() &&
                events.First().CorrelationId == "corr-123" &&
                events.First().Properties["MessageType"].ToString() == "OrderCreated" &&
                events.First().Properties["CorrelationId"].ToString() == "corr-123" &&
                events.First().Properties["CausationId"].ToString() == "caus-456" &&
                events.First().Properties["TenantId"].ToString() == "tenant-01" &&
                events.First().Properties["CompanyId"].ToString() == "company-02" &&
                events.First().Properties["k"].ToString() == "v"),
            Arg.Is<SendEventOptions>(opts => opts.PartitionKey == "corr-123"),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishRawAsync_WhenCorrelationIdIsNull_UsesTenantIdForPartitionKey()
    {
        var client = Substitute.For<EventHubProducerClient>();
        var publisher = new AzureEventHubsBrokerPublisher(client, _serializer);

        var message = new OutboxMessage(
            Guid.NewGuid(),
            "OrderCreated",
            new byte[] { 1 },
            null,
            null,
            ReadOnlyMemory<byte>.Empty,
            DateTimeOffset.UtcNow,
            null,
            null,
            0,
            0,
            null)
        {
            TenantId = "tenant-99"
        };

        var metadata = new OutboxMessageMetadata(null, null, null);
        var result = await publisher.PublishRawAsync(message, metadata, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        await client.Received(1).SendAsync(
            Arg.Is<IEnumerable<EventData>>(events =>
                events != null &&
                events.First().MessageId == message.Id.ToString() &&
                events.First().Properties["MessageType"].ToString() == "OrderCreated" &&
                events.First().Properties["TenantId"].ToString() == "tenant-99" &&
                !events.First().Properties.ContainsKey("CorrelationId") &&
                !events.First().Properties.ContainsKey("CausationId")),
            Arg.Is<SendEventOptions>(opts => opts.PartitionKey == "tenant-99"),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishRawAsync_WhenCancelledDuringShutdown_ReturnsFailAndRetryWithoutIncrementingRetryCount()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var client = Substitute.For<EventHubProducerClient>();
        var publisher = new AzureEventHubsBrokerPublisher(client, _serializer);

        client.SendAsync(Arg.Any<IEnumerable<EventData>>(), Arg.Any<SendEventOptions>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new TaskCanceledException("Graceful shutdown"));

        var message = new OutboxMessage(Guid.NewGuid(), "OrderCreated", new byte[] { 1 }, null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var result = await publisher.PublishRawAsync(message, default, new DispatchContext(cts.Token, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
        result.IncrementRetryCount.Should().BeFalse();
    }

    [Fact]
    public async Task PublishRawAsync_WhenTransientEventHubsException_ReturnsFailAndRetry()
    {
        var client = Substitute.For<EventHubProducerClient>();
        var publisher = new AzureEventHubsBrokerPublisher(client, _serializer);

        var ex = new EventHubsException(isTransient: true, "eventhub-name", "Server busy", EventHubsException.FailureReason.ServiceBusy);
        client.SendAsync(Arg.Any<IEnumerable<EventData>>(), Arg.Any<SendEventOptions>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(ex);

        var message = new OutboxMessage(Guid.NewGuid(), "OrderCreated", new byte[] { 1 }, null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var metadata = new OutboxMessageMetadata(null, null, null);

        var result = await publisher.PublishRawAsync(message, metadata, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
        result.Error.Should().BeSameAs(ex);
    }

    [Fact]
    public async Task PublishRawAsync_WhenGeneralException_ReturnsFailFatal()
    {
        var client = Substitute.For<EventHubProducerClient>();
        var publisher = new AzureEventHubsBrokerPublisher(client, _serializer);

        var ex = new InvalidOperationException("Fatal error");
        client.SendAsync(Arg.Any<IEnumerable<EventData>>(), Arg.Any<SendEventOptions>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(ex);

        var message = new OutboxMessage(Guid.NewGuid(), "OrderCreated", new byte[] { 1 }, null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var metadata = new OutboxMessageMetadata(null, null, null);

        var result = await publisher.PublishRawAsync(message, metadata, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeFalse();
        result.Error.Should().BeSameAs(ex);
    }

    [Fact]
    public async Task PublishRawAsync_WhenTenantBrokerRouterConfiguredWithProducerFactory_RoutesAndCachesTenantEventHubProducer()
    {
        var tenantClient = Substitute.For<EventHubProducerClient>();
        int factoryInvocations = 0;

        await using var publisher = new AzureEventHubsBrokerPublisher(
            "orders-hub",
            hubName =>
            {
                hubName.Should().Be("tenant-acme-orders-hub");
                Interlocked.Increment(ref factoryInvocations);
                return tenantClient;
            },
            _serializer);

        var router = Substitute.For<ITenantBrokerRouter>();
        router.ResolveDestination("tenant-acme", "orders-hub", "order.created")
            .Returns("tenant-acme-orders-hub");

        var message = new OutboxMessage(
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

        var context = new DispatchContext(CancellationToken.None, 1, router);
        var result1 = await publisher.PublishRawAsync(message, new OutboxMessageMetadata("corr-1", null, "order.created"), context);
        var result2 = await publisher.PublishRawAsync(message, new OutboxMessageMetadata("corr-1", null, "order.created"), context);

        result1.Success.Should().BeTrue();
        result2.Success.Should().BeTrue();
        factoryInvocations.Should().Be(1);
        await tenantClient.Received(2).SendAsync(
            Arg.Is<IEnumerable<EventData>>(events => events.First().Properties["TenantId"].ToString() == "tenant-acme"),
            Arg.Any<SendEventOptions>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Constructors_ValidationAndConnectionString_HandledCorrectly()
    {
        var fixedClient = Substitute.For<EventHubProducerClient>("Endpoint=sb://localhost/;SharedAccessKeyName=n;SharedAccessKey=aGVsbG8=", "named-hub");
        var fixedPub = new AzureEventHubsBrokerPublisher(fixedClient, _serializer);
        var r1 = Substitute.For<ITenantBrokerRouter>();
        r1.ResolveDestination(null, "named-hub", "evt").Returns("named-hub");
        (await fixedPub.PublishAsync(new MessageEnvelope<string>("a", new OutboxMessageMetadata(null, null, "evt")), new DispatchContext(CancellationToken.None, 1, r1))).Success.Should().BeTrue();
        r1.Received(1).ResolveDestination(null, "named-hub", "evt");
        await fixedPub.DisposeAsync();

        var blankClient = Substitute.For<EventHubProducerClient>();
        var blankPub = new AzureEventHubsBrokerPublisher(blankClient, _serializer);
        var r2 = Substitute.For<ITenantBrokerRouter>();
        r2.ResolveDestination(null, string.Empty, "evt").Returns(string.Empty);
        (await blankPub.PublishAsync(new MessageEnvelope<string>("a", new OutboxMessageMetadata(null, null, "evt")), new DispatchContext(CancellationToken.None, 1, r2))).Success.Should().BeTrue();
        r2.Received(1).ResolveDestination(null, string.Empty, "evt");

        Func<string, EventHubProducerClient> validFactory = _ => fixedClient;
        Action badHubFactory = () => _ = new AzureEventHubsBrokerPublisher("   ", validFactory, _serializer);
        badHubFactory.Should().Throw<ArgumentException>().WithParameterName("defaultEventHubName");

        Action nullFactory = () => _ = new AzureEventHubsBrokerPublisher("hub", (Func<string, EventHubProducerClient>)null!, _serializer);
        nullFactory.Should().Throw<ArgumentNullException>().WithParameterName("producerClientFactory");

        Action badConn = () => _ = new AzureEventHubsBrokerPublisher("   ", "hub", _serializer);
        badConn.Should().Throw<ArgumentException>().WithParameterName("connectionString");

        Action badHubConn = () => _ = new AzureEventHubsBrokerPublisher("Endpoint=sb://x.servicebus.windows.net/;SharedAccessKeyName=n;SharedAccessKey=k", "   ", _serializer);
        badHubConn.Should().Throw<ArgumentException>().WithParameterName("defaultEventHubName");

        await using var connPub = new AzureEventHubsBrokerPublisher("Endpoint=sb://x.servicebus.windows.net/;SharedAccessKeyName=n;SharedAccessKey=k", "hub", _serializer);
        connPub.BrokerSystemName.Should().Be("azure_event_hubs");
    }

    [Fact]
    public async Task PublishAsync_And_PublishBatchAsync_PropertiesPartitionKeyBatchFallbackCancelAndDispose_HandledCorrectly()
    {
        var defaultClient = Substitute.For<EventHubProducerClient>();
        var tenantClient = Substitute.For<EventHubProducerClient>();
        var clients = new Dictionary<string, EventHubProducerClient>
        {
            ["default-hub"] = defaultClient,
            ["tenant-hub"] = tenantClient
        };
        var publisher = new AzureEventHubsBrokerPublisher("default-hub", name => clients[name], _serializer);
        _serializer.Serialize("data").Returns(new byte[] { 1, 2 });

        var router = Substitute.For<ITenantBrokerRouter>();
        router.ResolveDestination("t1", "default-hub", "order.evt").Returns("tenant-hub");
        router.ResolveDestination("t2", "default-hub", "order.blank").Returns("   ");

        // Explicit PartitionKey, MessageId (upper > lower), TenantId, CompanyId
        var m1 = new MessageEnvelope<string>("data", new OutboxMessageMetadata("corr-1", "caus-1", "order.evt", tenantId: "t1", companyId: "c1",
            entries: new[] { new MetadataEntry("PartitionKey", "pk-explicit"), new MetadataEntry("MessageId", "mid-upper"), new MetadataEntry("message_id", "mid-lower") }));
        (await publisher.PublishAsync(m1, new DispatchContext(CancellationToken.None, 1, router))).Success.Should().BeTrue();
        router.Received(1).ResolveDestination("t1", "default-hub", "order.evt");
        await tenantClient.Received(1).SendAsync(
            Arg.Is<IEnumerable<EventData>>(e =>
                e.First().MessageId == "mid-upper" &&
                (string)e.First().Properties["TenantId"] == "t1" &&
                (string)e.First().Properties["CompanyId"] == "c1"),
            Arg.Is<SendEventOptions>(o => o.PartitionKey == "pk-explicit"),
            Arg.Any<CancellationToken>());

        // PartitionKey falls back CorrelationId -> TenantId; message_id lowercase; null/empty TenantId & CompanyId excluded
        var m2 = new MessageEnvelope<string>("data", new OutboxMessageMetadata("corr-pk", null, "order.blank", tenantId: "t2", companyId: "",
            entries: new[] { new MetadataEntry("message_id", "mid-lower") }));
        (await publisher.PublishAsync(m2, new DispatchContext(CancellationToken.None, 1, router))).Success.Should().BeTrue();
        await defaultClient.Received(1).SendAsync(
            Arg.Is<IEnumerable<EventData>>(e => e.First().MessageId == "mid-lower" && !e.First().Properties.ContainsKey("CompanyId")),
            Arg.Is<SendEventOptions>(o => o.PartitionKey == "corr-pk"),
            Arg.Any<CancellationToken>());

        var m3 = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, "order.blank", tenantId: "t-pk", companyId: null));
        (await publisher.PublishAsync(m3, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await defaultClient.Received(1).SendAsync(
            Arg.Is<IEnumerable<EventData>>(e => e.First().MessageId == null && !e.First().Properties.ContainsKey("CompanyId")),
            Arg.Is<SendEventOptions>(o => o.PartitionKey == "t-pk"),
            Arg.Any<CancellationToken>());

        var m4 = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, "order.blank", tenantId: null, companyId: null));
        (await publisher.PublishAsync(m4, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await defaultClient.Received(1).SendAsync(
            Arg.Is<IEnumerable<EventData>>(e => !e.First().Properties.ContainsKey("TenantId") && !e.First().Properties.ContainsKey("CompanyId")),
            Arg.Is<SendEventOptions>(o => o.PartitionKey == null),
            Arg.Any<CancellationToken>());

        // Cancellation without retry increment
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        defaultClient.SendAsync(Arg.Any<IEnumerable<EventData>>(), Arg.Any<SendEventOptions>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new OperationCanceledException(cts.Token));
        var cancelRes = await publisher.PublishAsync(m4, new DispatchContext(cts.Token, 1));
        cancelRes.ShouldRetry.Should().BeTrue();
        cancelRes.IncrementRetryCount.Should().BeFalse();

        // Batch FillIncomplete when 2nd batch creation throws after 1st batch succeeded
        var firstBatch = EventHubsModelFactory.EventDataBatch(1024, new List<EventData>(), new CreateBatchOptions(), _ => true);
        defaultClient.CreateBatchAsync(Arg.Any<CreateBatchOptions>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(firstBatch), ValueTask.FromException<EventDataBatch>(new InvalidOperationException("2nd failed")));
        defaultClient.SendAsync(Arg.Any<EventDataBatch>(), Arg.Any<CancellationToken>()).Returns(Task.CompletedTask);
        var small1 = new MessageEnvelope<string>("data", new OutboxMessageMetadata("p1", null, "t"));
        var small2 = new MessageEnvelope<string>("data", new OutboxMessageMetadata("p2", null, "t"));
        var partialResults = await publisher.PublishBatchAsync(new[] { small1, small2 }, new DispatchContext(CancellationToken.None, 1));
        partialResults[0].Success.Should().BeTrue();
        partialResults[1].Success.Should().BeFalse();

        // DisposeAsync disposes cached clients
        await publisher.DisposeAsync();
        await defaultClient.Received(1).DisposeAsync();
        await tenantClient.Received(1).DisposeAsync();
    }

    [Fact]
    public async Task PublishRawAsync_PrecedencePartitionKeyNullMessageTypeAndFixedMisroute_HandledCorrectly()
    {
        var fixedClient = Substitute.For<EventHubProducerClient>("Endpoint=sb://localhost/;SharedAccessKeyName=n;SharedAccessKey=aGVsbG8=", "base-hub");
        var publisher = new AzureEventHubsBrokerPublisher(fixedClient, _serializer);

        var msg = new OutboxMessage(Guid.NewGuid(), "evt", new byte[] { 9 }, "msg-corr", "msg-caus", ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null)
        {
            TenantId = "msg-t",
            CompanyId = "msg-c"
        };

        var meta = new OutboxMessageMetadata("meta-corr", "meta-caus", null, tenantId: "meta-t", companyId: "meta-c",
            entries: new[] { new MetadataEntry("PartitionKey", "pk-raw") });
        (await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await fixedClient.Received(1).SendAsync(
            Arg.Is<IEnumerable<EventData>>(e =>
                e.First().CorrelationId == "meta-corr" &&
                (string)e.First().Properties["CausationId"] == "meta-caus" &&
                (string)e.First().Properties["TenantId"] == "meta-t" &&
                (string)e.First().Properties["CompanyId"] == "meta-c"),
            Arg.Is<SendEventOptions>(o => o.PartitionKey == "pk-raw"),
            Arg.Any<CancellationToken>());

        // Message fallback + null MessageType passes empty string
        var msgNullType = msg with { MessageType = null! };
        var router = Substitute.For<ITenantBrokerRouter>();
        router.ResolveDestination("msg-t", "base-hub", string.Empty).Returns("base-hub");
        (await publisher.PublishRawAsync(msgNullType, default, new DispatchContext(CancellationToken.None, 1, router))).Success.Should().BeTrue();
        router.Received(1).ResolveDestination("msg-t", "base-hub", string.Empty);
        await fixedClient.Received(1).SendAsync(
            Arg.Is<IEnumerable<EventData>>(e =>
                e.First().CorrelationId == "msg-corr" &&
                (string)e.First().Properties["CausationId"] == "msg-caus" &&
                (string)e.First().Properties["TenantId"] == "msg-t" &&
                (string)e.First().Properties["CompanyId"] == "msg-c"),
            Arg.Is<SendEventOptions>(o => o.PartitionKey == "msg-corr"),
            Arg.Any<CancellationToken>());

        // PartitionKey falls back to tenantId when correlationId is null
        var msgTenantOnly = msg with { CorrelationId = null };
        (await publisher.PublishRawAsync(msgTenantOnly, default, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await fixedClient.Received(1).SendAsync(
            Arg.Any<IEnumerable<EventData>>(),
            Arg.Is<SendEventOptions>(o => o.PartitionKey == "msg-t"),
            Arg.Any<CancellationToken>());

        // Misrouted fixed producer fails fatally with hub name
        var badRouter = Substitute.For<ITenantBrokerRouter>();
        badRouter.ResolveDestination(null, "base-hub", "evt").Returns("other-hub");
        var misrouted = await publisher.PublishAsync(new MessageEnvelope<string>("a", new OutboxMessageMetadata(null, null, "evt")), new DispatchContext(CancellationToken.None, 1, badRouter));
        misrouted.Success.Should().BeFalse();
        misrouted.ShouldRetry.Should().BeFalse();
        misrouted.Error.Should().BeOfType<InvalidOperationException>().Which.Message.Should().Contain("other-hub");
    }
}
