// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Brokers.GooglePubSub;
using EricksonLopez.Outbox.MultiTenancy;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Grpc.Core;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Brokers;

public class GooglePubSubBrokerPublisherTests
{
    [Fact]
    public async Task PublishAsync_Should_Throw_NotSupportedException()
    {
        var client = Substitute.For<PublisherServiceApiClient>();
        var publisher = new GooglePubSubBrokerPublisher(client, "project-id");

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, null));
        var act = () => publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        var ex = await Assert.ThrowsAsync<NotSupportedException>(async () => await act());
        ex.Message.Should().Be("Use PublishRawAsync for dispatcher-initiated publishing. Strongly-typed publish via the Outbox stores the message first.");
    }

    [Fact]
    public async Task PublishBatchAsync_Should_Throw_NotSupportedException()
    {
        var client = Substitute.For<PublisherServiceApiClient>();
        var publisher = new GooglePubSubBrokerPublisher(client, "project-id");

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, null));
        var act = () => publisher.PublishBatchAsync(new[] { msg }, new DispatchContext(CancellationToken.None, 1));

        var ex = await Assert.ThrowsAsync<NotSupportedException>(async () => await act());
        ex.Message.Should().Be("Use PublishRawAsync for dispatcher-initiated publishing. Strongly-typed publish via the Outbox stores the message first.");
    }

    [Fact]
    public async Task PublishBatchAsync_WithEmptyList_Should_Throw_NotSupportedException()
    {
        var client = Substitute.For<PublisherServiceApiClient>();
        var publisher = new GooglePubSubBrokerPublisher(client, "project-id");

        var act = () => publisher.PublishBatchAsync(Array.Empty<MessageEnvelope<string>>(), new DispatchContext(CancellationToken.None, 1));

        var ex = await Assert.ThrowsAsync<NotSupportedException>(async () => await act());
        ex.Message.Should().Be("Use PublishRawAsync for dispatcher-initiated publishing. Strongly-typed publish via the Outbox stores the message first.");
    }

    [Fact]
    public async Task PublishRawAsync_Should_Succeed()
    {
        var client = Substitute.For<PublisherServiceApiClient>();
        var publisher = new GooglePubSubBrokerPublisher(client, "project-id");

        var payload = System.Text.Encoding.UTF8.GetBytes("test_payload");
        var msg = new OutboxMessage(Guid.NewGuid(), "alias", payload, null, null, System.Text.Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var meta = new OutboxMessageMetadata("corr", "caus", "type", new[] { new MetadataEntry("k", "v") });
        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();

        await client.Received(1).PublishAsync(
            Arg.Is<TopicName>(t => t.TopicId == "alias" && t.ProjectId == "project-id"),
            Arg.Is<IEnumerable<PubsubMessage>>(msgs =>
                msgs.FirstOrDefault() != null &&
                msgs.First().Data.ToStringUtf8() == "test_payload" &&
                msgs.First().Attributes["message_type"] == "alias" &&
                msgs.First().Attributes["correlation_id"] == "corr" &&
                msgs.First().Attributes["causation_id"] == "caus" &&
                msgs.First().Attributes["k"] == "v"),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishRawAsync_Should_Use_Custom_TopicNamingStrategy()
    {
        var client = Substitute.For<PublisherServiceApiClient>();
        client.PublishAsync(Arg.Any<TopicName>(), Arg.Any<IEnumerable<PubsubMessage>>(), Arg.Any<CancellationToken>()).Returns(new PublishResponse());

        // Pass custom strategy
        var publisher = new GooglePubSubBrokerPublisher(client, "project-id", alias => $"custom-{alias}");

        var payload = System.Text.Encoding.UTF8.GetBytes("{\"data\":\"val\"}");
        var msg = new OutboxMessage(Guid.NewGuid(), "alias", payload, null, null, System.Text.Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var meta = new OutboxMessageMetadata(null, null, null);
        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();

        await client.Received(1).PublishAsync(
            Arg.Is<TopicName>(t => t.TopicId == "custom-alias" && t.ProjectId == "project-id"),
            Arg.Is<IEnumerable<PubsubMessage>>(msgs =>
                msgs.FirstOrDefault() != null &&
                msgs.First().Data.ToStringUtf8() == "{\"data\":\"val\"}"),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishRawAsync_Should_Fail()
    {
        var client = Substitute.For<PublisherServiceApiClient>();
        client.PublishAsync(Arg.Any<TopicName>(), Arg.Any<IEnumerable<PubsubMessage>>(), Arg.Any<CancellationToken>()).ThrowsAsync(new InvalidOperationException("test"));
        var publisher = new GooglePubSubBrokerPublisher(client, "project-id");

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", Array.Empty<byte>(), null, null, System.Text.Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var meta = new OutboxMessageMetadata(null, null, null);
        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
    }

    [Fact]
    public void Constructor_Should_Throw_On_Null_Client()
    {
        Action act = () => _ = new GooglePubSubBrokerPublisher(null!, "project-id");
        act.Should().Throw<ArgumentNullException>().WithParameterName("client");
    }

    [Fact]
    public void Constructor_Should_Throw_On_Empty_ProjectId()
    {
        var client = Substitute.For<PublisherServiceApiClient>();
        Action act1 = () => _ = new GooglePubSubBrokerPublisher(client, null!);
        Action act2 = () => _ = new GooglePubSubBrokerPublisher(client, "");
        Action act3 = () => _ = new GooglePubSubBrokerPublisher(client, "   ");

        act1.Should().Throw<ArgumentException>().WithMessage("*projectId cannot be null or empty.*").WithParameterName("projectId");
        act2.Should().Throw<ArgumentException>().WithMessage("*projectId cannot be null or empty.*").WithParameterName("projectId");
        act3.Should().Throw<ArgumentException>().WithMessage("*projectId cannot be null or empty.*").WithParameterName("projectId");
    }

    [Fact]
    public async Task PublishRawAsync_DefaultTopicNamingStrategy_ReplacesDotsWithDashesAndLowercases()
    {
        var client = Substitute.For<PublisherServiceApiClient>();
        var publisher = new GooglePubSubBrokerPublisher(client, "project-id");

        var payload = System.Text.Encoding.UTF8.GetBytes("test");
        var msg = new OutboxMessage(Guid.NewGuid(), "Order.Payment.Completed.V1", payload, null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var meta = new OutboxMessageMetadata(null, null, null);

        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));
        result.Success.Should().BeTrue();

        await client.Received(1).PublishAsync(
            Arg.Is<TopicName>(t => t.TopicId == "order-payment-completed-v1" && t.ProjectId == "project-id"),
            Arg.Any<IEnumerable<PubsubMessage>>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishRawAsync_WhenTenantBrokerRouterConfigured_PublishesToResolvedTenantTopic()
    {
        var client = Substitute.For<PublisherServiceApiClient>();
        var publisher = new GooglePubSubBrokerPublisher(client, "project-id");

        var router = Substitute.For<ITenantBrokerRouter>();
        router.ResolveDestination("tenant-acme", "order-created", "order.created")
            .Returns("tenant-acme-order-created");

        var payload = System.Text.Encoding.UTF8.GetBytes("{\"id\":1}");
        var msg = new OutboxMessage(
            Guid.NewGuid(),
            "order.created",
            payload,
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
        await client.Received(1).PublishAsync(
            Arg.Is<TopicName>(t => t.ProjectId == "project-id" && t.TopicId == "tenant-acme-order-created"),
            Arg.Is<IEnumerable<PubsubMessage>>(msgs => msgs.First().Attributes["tenant_id"] == "tenant-acme"),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_And_PublishBatchAsync_WithSerializer_PublishAndClassifyErrors()
    {
        var client = Substitute.For<PublisherServiceApiClient>();
        Action nullSer = () => _ = new GooglePubSubBrokerPublisher(client, "project-id", (EricksonLopez.Outbox.Serialization.IOutboxSerializer)null!);
        nullSer.Should().Throw<ArgumentNullException>().WithParameterName("serializer");

        var serializer = Substitute.For<EricksonLopez.Outbox.Serialization.IOutboxSerializer>();
        serializer.Serialize("hello").Returns(new byte[] { 1, 2 });
        serializer.Serialize("world").Returns(new byte[] { 3, 4 });

        var publisher = new GooglePubSubBrokerPublisher(client, "project-id", serializer);
        publisher.BrokerSystemName.Should().Be("gcp_pubsub");

        var r1 = await publisher.PublishAsync(new MessageEnvelope<string>("hello", default), new DispatchContext(CancellationToken.None, 1));
        r1.Success.Should().BeTrue();
        await client.Received(1).PublishAsync(
            Arg.Is<TopicName>(t => t.TopicId == "string"),
            Arg.Is<IEnumerable<PubsubMessage>>(msgs => msgs.First().Data.Length == 2),
            Arg.Any<CancellationToken>());

        var rCustom = await publisher.PublishAsync(
            new MessageEnvelope<string>("hello", new OutboxMessageMetadata(null, null, "custom.evt")),
            new DispatchContext(CancellationToken.None, 1));
        rCustom.Success.Should().BeTrue();
        await client.Received(1).PublishAsync(
            Arg.Is<TopicName>(t => t.TopicId == "custom-evt"),
            Arg.Any<IEnumerable<PubsubMessage>>(),
            Arg.Any<CancellationToken>());

        var batch = await publisher.PublishBatchAsync(
            new[]
            {
                new MessageEnvelope<string>("hello", new OutboxMessageMetadata("c1", "ca1", "custom.evt")),
                new MessageEnvelope<string>("world", default)
            },
            new DispatchContext(CancellationToken.None, 1));
        batch.Should().HaveCount(2).And.OnlyContain(r => r.Success);

        Func<Task> nullBatch = async () => await publisher.PublishBatchAsync<string>(null!, new DispatchContext(CancellationToken.None, 1));
        await nullBatch.Should().ThrowExactlyAsync<ArgumentNullException>().WithParameterName("messages");

        // Serializer failure is classified as FailAndRetry
        var throwingSerializer = Substitute.For<EricksonLopez.Outbox.Serialization.IOutboxSerializer>();
        throwingSerializer.When(s => s.Serialize(Arg.Any<string>())).Do(_ => throw new InvalidOperationException("ser fail"));
        var errPub = new GooglePubSubBrokerPublisher(client, "project-id", throwingSerializer);
        var errRes = await errPub.PublishAsync(new MessageEnvelope<string>("hello", default), new DispatchContext(CancellationToken.None, 1));
        errRes.Success.Should().BeFalse();
        errRes.ShouldRetry.Should().BeTrue();
    }

    [Fact]
    public async Task PublishRawAsync_TopicParsingAttributesOrderingKeyLimitsAndExceptions_HandledCorrectly()
    {
        var client = Substitute.For<PublisherServiceApiClient>();
        var publisher = new GooglePubSubBrokerPublisher(client, "project-id");

        Func<Task> nullMsg = async () => await publisher.PublishRawAsync(null!, default, new DispatchContext(CancellationToken.None, 1));
        await nullMsg.Should().ThrowExactlyAsync<ArgumentNullException>().WithParameterName("message");

        // 1. Full TopicName parse + ordering key + reserved goog prefix + 100-attribute cap + message fallbacks
        var entries = new List<MetadataEntry>
        {
            new("gcp-ordering-key", "ord-1"),
            new("googReserved", "skip"),
            new("   ", "skip-blank"),
            new("nullVal", null!)
        };
        for (int i = 0; i < 105; i++)
        {
            entries.Add(new($"attr_{i}", $"val_{i}"));
        }

        var router = Substitute.For<ITenantBrokerRouter>();
        router.ResolveDestination("msg-t", "", "").Returns("projects/other-proj/topics/full-topic");

        var msg = new OutboxMessage(Guid.NewGuid(), null!, new byte[] { 9 }, "msg-corr", "msg-caus", ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null)
        {
            TenantId = "msg-t",
            CompanyId = "msg-c"
        };
        var meta = new OutboxMessageMetadata(null, null, null, entries.ToArray());

        var res = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1, router));
        res.Success.Should().BeTrue();
        await client.Received(1).PublishAsync(
            Arg.Is<TopicName>(t => t.ProjectId == "other-proj" && t.TopicId == "full-topic"),
            Arg.Is<IEnumerable<PubsubMessage>>(msgs =>
                msgs.First().OrderingKey == "ord-1" &&
                !msgs.First().Attributes.ContainsKey("gcp-ordering-key") &&
                msgs.First().Attributes["message_id"] == msg.Id.ToString() &&
                msgs.First().Attributes.Count == 100 &&
                !msgs.First().Attributes.ContainsKey("googReserved") &&
                msgs.First().Attributes["correlation_id"] == "msg-corr" &&
                msgs.First().Attributes["causation_id"] == "msg-caus" &&
                msgs.First().Attributes["company_id"] == "msg-c"),
            Arg.Any<CancellationToken>());

        // 1b. Metadata overrides message CorrelationId/CausationId/TenantId/CompanyId
        var clientOverride = Substitute.For<PublisherServiceApiClient>();
        var pubOverride = new GooglePubSubBrokerPublisher(clientOverride, "project-id");
        var metaOverride = new OutboxMessageMetadata("meta-corr", "meta-caus", null, tenantId: "meta-t", companyId: "meta-c");
        var msgOverride = msg with { MessageType = "evt" };
        (await pubOverride.PublishRawAsync(msgOverride, metaOverride, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await clientOverride.Received(1).PublishAsync(
            Arg.Any<TopicName>(),
            Arg.Is<IEnumerable<PubsubMessage>>(msgs =>
                msgs.First().Attributes["tenant_id"] == "meta-t" &&
                msgs.First().Attributes["correlation_id"] == "meta-corr" &&
                msgs.First().Attributes["causation_id"] == "meta-caus" &&
                msgs.First().Attributes["company_id"] == "meta-c"),
            Arg.Any<CancellationToken>());

        // 2. Empty gcp-ordering-key treated as normal attribute (not OrderingKey)
        var client2 = Substitute.For<PublisherServiceApiClient>();
        var pub2 = new GooglePubSubBrokerPublisher(client2, "project-id");
        var msg2 = new OutboxMessage(Guid.NewGuid(), "evt", new byte[] { 1 }, null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null);
        await pub2.PublishRawAsync(msg2, new OutboxMessageMetadata(null, null, null, new[] { new MetadataEntry("gcp-ordering-key", "") }), new DispatchContext(CancellationToken.None, 1));
        await client2.Received(1).PublishAsync(
            Arg.Any<TopicName>(),
            Arg.Is<IEnumerable<PubsubMessage>>(msgs => msgs.First().OrderingKey == string.Empty && msgs.First().Attributes.ContainsKey("gcp-ordering-key")),
            Arg.Any<CancellationToken>());

        // 3. Cancellation without incrementing retry count
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        client2.PublishAsync(Arg.Any<TopicName>(), Arg.Any<IEnumerable<PubsubMessage>>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new OperationCanceledException(cts.Token));
        var cancelRes = await pub2.PublishRawAsync(msg2, default, new DispatchContext(cts.Token, 1));
        cancelRes.Success.Should().BeFalse();
        cancelRes.ShouldRetry.Should().BeTrue();
        cancelRes.IncrementRetryCount.Should().BeFalse();

        // 3b. Non-cancellation exception while token IS canceled must still increment retry count
        client2.PublishAsync(Arg.Any<TopicName>(), Arg.Any<IEnumerable<PubsubMessage>>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new InvalidOperationException("io error"));
        var nonCancelWhileCanceled = await pub2.PublishRawAsync(msg2, default, new DispatchContext(cts.Token, 1));
        nonCancelWhileCanceled.Success.Should().BeFalse();
        nonCancelWhileCanceled.ShouldRetry.Should().BeTrue();
        nonCancelWhileCanceled.IncrementRetryCount.Should().BeTrue();

        // 4. Fatal and transient RpcException status codes
        foreach (var fatalCode in new[] { StatusCode.InvalidArgument, StatusCode.NotFound, StatusCode.PermissionDenied, StatusCode.Unauthenticated, StatusCode.FailedPrecondition, StatusCode.Unimplemented })
        {
            client2.PublishAsync(Arg.Any<TopicName>(), Arg.Any<IEnumerable<PubsubMessage>>(), Arg.Any<CancellationToken>())
                .ThrowsAsync(new RpcException(new Status(fatalCode, "fatal")));
            (await pub2.PublishRawAsync(msg2, default, new DispatchContext(CancellationToken.None, 1))).ShouldRetry.Should().BeFalse();
        }

        client2.PublishAsync(Arg.Any<TopicName>(), Arg.Any<IEnumerable<PubsubMessage>>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new RpcException(new Status(StatusCode.Unavailable, "transient")));
        (await pub2.PublishRawAsync(msg2, default, new DispatchContext(CancellationToken.None, 1))).ShouldRetry.Should().BeTrue();
    }
}








