// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amazon.SQS;
using Amazon.SQS.Model;
using AwesomeAssertions;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Brokers.AwsSqs;
using EricksonLopez.Outbox.MultiTenancy;
using EricksonLopez.Outbox.Serialization;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Brokers;

public class AwsSqsBrokerPublisherTests
{
    [Fact]
    public void Constructor_NullGuards()
    {
        var sqs = Substitute.For<IAmazonSQS>();
        var serializer = Substitute.For<IOutboxSerializer>();

        Action act1 = () => { _ = new AwsSqsBrokerPublisher(null!, serializer, "http://localhost/queue"); };
        act1.Should().Throw<ArgumentNullException>().WithParameterName("sqsClient");

        Action act2 = () => { _ = new AwsSqsBrokerPublisher(sqs, null!, "http://localhost/queue"); };
        act2.Should().Throw<ArgumentNullException>().WithParameterName("serializer");

        Action act3 = () => { _ = new AwsSqsBrokerPublisher(sqs, serializer, null!); };
        act3.Should().Throw<ArgumentNullException>().WithParameterName("queueUrl");
    }

    [Fact]
    public async Task PublishAsync_WhenFifoQueueAndNoMetadata_SetsDefaultGroupAndGeneratedDeduplicationId()
    {
        var sqs = Substitute.For<IAmazonSQS>();
        var serializer = Substitute.For<IOutboxSerializer>();
        serializer.Serialize("data").Returns(new byte[] { 1 });

        var publisher = new AwsSqsBrokerPublisher(sqs, serializer, "http://localhost/my-queue.fifo");
        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, null));

        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));
        result.Success.Should().BeTrue();

        await sqs.Received(1).SendMessageAsync(Arg.Is<SendMessageRequest>(r =>
            r.QueueUrl == "http://localhost/my-queue.fifo" &&
            r.MessageGroupId == "default-group" &&
            !string.IsNullOrEmpty(r.MessageDeduplicationId) &&
            r.MessageDeduplicationId.Length > 0 &&
            !r.MessageAttributes.ContainsKey("CorrelationId") &&
            !r.MessageAttributes.ContainsKey("MessageType")),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_WhenNonFifoQueue_DoesNotSetGroupIdOrDeduplicationId()
    {
        var sqs = Substitute.For<IAmazonSQS>();
        var serializer = Substitute.For<IOutboxSerializer>();
        serializer.Serialize("data").Returns(new byte[] { 1 });

        var publisher = new AwsSqsBrokerPublisher(sqs, serializer, "http://localhost/standard-queue");
        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata("c1", "ca1", "type1"));

        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));
        result.Success.Should().BeTrue();

        await sqs.Received(1).SendMessageAsync(Arg.Is<SendMessageRequest>(r =>
            r.QueueUrl == "http://localhost/standard-queue" &&
            r.MessageGroupId == null &&
            r.MessageDeduplicationId == null &&
            r.MessageAttributes["CorrelationId"].StringValue == "c1" &&
            r.MessageAttributes["MessageType"].StringValue == "type1"),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_WhenValidMessage_SendsToSqs()
    {
        var sqs = Substitute.For<IAmazonSQS>();
        var serializer = Substitute.For<IOutboxSerializer>();
        serializer.Serialize("data").Returns(new byte[] { 1, 2, 3 });

        var publisher = new AwsSqsBrokerPublisher(sqs, serializer, "http://localhost/queue.fifo");

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata("corr", "caus", "type", new[] { new MetadataEntry("k", "v") }));
        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        await sqs.Received(1).SendMessageAsync(Arg.Is<SendMessageRequest>(r =>
            r.QueueUrl == "http://localhost/queue.fifo" &&
            r.MessageGroupId == "corr" &&
            r.MessageDeduplicationId == "caus" &&
            r.MessageAttributes["CorrelationId"].DataType == "String" &&
            r.MessageAttributes["CorrelationId"].StringValue == "corr" &&
            r.MessageAttributes["MessageType"].DataType == "String" &&
            r.MessageAttributes["MessageType"].StringValue == "type" &&
            r.MessageAttributes["k"].DataType == "String" &&
            r.MessageAttributes["k"].StringValue == "v"), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_WhenHttpErrorOccurs_ReturnsFailAndRetry()
    {
        var sqs = Substitute.For<IAmazonSQS>();
        var ex = new AmazonSQSException("test") { StatusCode = System.Net.HttpStatusCode.InternalServerError };
        sqs.SendMessageAsync(Arg.Any<SendMessageRequest>(), Arg.Any<CancellationToken>()).ThrowsAsync(ex);

        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new AwsSqsBrokerPublisher(sqs, serializer, "http://localhost/queue");

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, null));
        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
    }

    [Fact]
    public async Task PublishAsync_WhenTooManyRequests_ReturnsFailAndRetry()
    {
        var sqs = Substitute.For<IAmazonSQS>();
        var ex = new AmazonSQSException("test") { StatusCode = System.Net.HttpStatusCode.TooManyRequests };
        sqs.SendMessageAsync(Arg.Any<SendMessageRequest>(), Arg.Any<CancellationToken>()).ThrowsAsync(ex);

        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new AwsSqsBrokerPublisher(sqs, serializer, "http://localhost/queue");

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, null));
        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
    }

    [Fact]
    public async Task PublishAsync_WhenFatalErrorOccurs_ReturnsFailWithoutRetry()
    {
        var sqs = Substitute.For<IAmazonSQS>();
        sqs.SendMessageAsync(Arg.Any<SendMessageRequest>(), Arg.Any<CancellationToken>()).ThrowsAsync(new InvalidOperationException("fatal"));

        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new AwsSqsBrokerPublisher(sqs, serializer, "http://localhost/queue");

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, null));
        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeFalse();
        result.Error.Should().BeOfType<InvalidOperationException>().Which.Message.Should().Be("fatal");
    }

    [Fact]
    public async Task PublishBatchAsync_WhenValidBatch_SendsBatchToSqs()
    {
        var sqs = Substitute.For<IAmazonSQS>();
        sqs.SendMessageBatchAsync(Arg.Any<SendMessageBatchRequest>(), Arg.Any<CancellationToken>()).Returns(new SendMessageBatchResponse { Failed = new List<BatchResultErrorEntry>() });

        var serializer = Substitute.For<IOutboxSerializer>();
        serializer.Serialize("data").Returns(new byte[] { 1, 2, 3 });
        var publisher = new AwsSqsBrokerPublisher(sqs, serializer, "http://localhost/queue");

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata("corr", "caus", "type1", new[] { new MetadataEntry("k", "v") }));
        var result = await publisher.PublishBatchAsync(new[] { msg }, new DispatchContext(CancellationToken.None, 1));

        result.Count.Should().Be(1);
        result[0].Success.Should().BeTrue();
        await sqs.Received(1).SendMessageBatchAsync(Arg.Is<SendMessageBatchRequest>(r =>
            r.QueueUrl == "http://localhost/queue" &&
            r.Entries.Count == 1 &&
            r.Entries[0].MessageBody != null &&
            r.Entries[0].MessageAttributes.ContainsKey("MessageType")), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishBatchAsync_WhenTooManyRequests_ReturnsFailAndRetry()
    {
        var sqs = Substitute.For<IAmazonSQS>();
        var ex = new AmazonSQSException("rate limit") { StatusCode = System.Net.HttpStatusCode.TooManyRequests };
        sqs.SendMessageBatchAsync(Arg.Any<SendMessageBatchRequest>(), Arg.Any<CancellationToken>()).ThrowsAsync(ex);

        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new AwsSqsBrokerPublisher(sqs, serializer, "http://localhost/queue");

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, null));
        var result = await publisher.PublishBatchAsync(new[] { msg }, new DispatchContext(CancellationToken.None, 1));

        result.Count.Should().Be(1);
        result[0].Success.Should().BeFalse();
        result[0].ShouldRetry.Should().BeTrue();
    }

    [Fact]
    public async Task PublishBatchAsync_WhenBatchHasFailedEntries_ReturnsFailure()
    {
        var sqs = Substitute.For<IAmazonSQS>();
        sqs.SendMessageBatchAsync(Arg.Any<SendMessageBatchRequest>(), Arg.Any<CancellationToken>()).Returns(new SendMessageBatchResponse { Failed = new List<BatchResultErrorEntry> { new BatchResultErrorEntry() } });

        var serializer = Substitute.For<IOutboxSerializer>();
        var publisher = new AwsSqsBrokerPublisher(sqs, serializer, "http://localhost/queue");

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, null));
        var result = await publisher.PublishBatchAsync(new[] { msg }, new DispatchContext(CancellationToken.None, 1));

        result.Count.Should().Be(1);
        result[0].Success.Should().BeFalse();
        result[0].ShouldRetry.Should().BeTrue();
        result[0].Error.Should().BeOfType<InvalidOperationException>().Which.Message.Should().Be("SQS Batch Send failed for 1 messages.");
    }

    [Fact]
    public async Task PublishRawAsync_WhenValidMessage_SendsToSqs()
    {
        var sqs = Substitute.For<IAmazonSQS>();
        var serializer = Substitute.For<IOutboxSerializer>();

        var publisher = new AwsSqsBrokerPublisher(sqs, serializer, "http://localhost/queue");

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", Array.Empty<byte>(), null, null, System.Text.Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var meta = new OutboxMessageMetadata("corr", "caus", "type", new[] { new MetadataEntry("k", "v") });
        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        await sqs.Received(1).SendMessageAsync(Arg.Is<SendMessageRequest>(r =>
            r.QueueUrl == "http://localhost/queue" &&
            r.MessageAttributes["MessageType"].DataType == "String" &&
            r.MessageAttributes["MessageType"].StringValue == "alias" &&
            r.MessageAttributes["CorrelationId"].DataType == "String" &&
            r.MessageAttributes["CorrelationId"].StringValue == "corr" &&
            r.MessageAttributes["k"].DataType == "String" &&
            r.MessageAttributes["k"].StringValue == "v"), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishRawAsync_WhenExceptionThrown_ReturnsFailAndRetry()
    {
        var sqs = Substitute.For<IAmazonSQS>();
        sqs.SendMessageAsync(Arg.Any<SendMessageRequest>(), Arg.Any<CancellationToken>()).ThrowsAsync(new InvalidOperationException("test"));
        var serializer = Substitute.For<IOutboxSerializer>();

        var publisher = new AwsSqsBrokerPublisher(sqs, serializer, "http://localhost/queue");

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", Array.Empty<byte>(), null, null, System.Text.Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var meta = new OutboxMessageMetadata(null, null, null);
        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
    }

    [Fact]
    public async Task PublishRawAsync_WhenTenantBrokerRouterConfigured_SendsToResolvedTenantQueueUrl()
    {
        var sqs = Substitute.For<IAmazonSQS>();
        var publisher = new AwsSqsBrokerPublisher(sqs, "http://localhost/orders");

        var router = Substitute.For<ITenantBrokerRouter>();
        router.ResolveDestination("tenant-acme", "http://localhost/orders", "order.created")
            .Returns("http://localhost/tenant-acme-orders.fifo");

        var msgId = Guid.NewGuid();
        var msg = new OutboxMessage(
            msgId,
            "order.created",
            System.Text.Encoding.UTF8.GetBytes("{\"ok\":true}"),
            null,
            null,
            System.Text.Encoding.UTF8.GetBytes("{}"),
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
            new OutboxMessageMetadata(null, null, "order.created"),
            new DispatchContext(CancellationToken.None, 1, router));

        result.Success.Should().BeTrue();
        await sqs.Received(1).SendMessageAsync(
            Arg.Is<SendMessageRequest>(r =>
                r.QueueUrl == "http://localhost/tenant-acme-orders.fifo" &&
                r.MessageGroupId == "tenant-acme" &&
                r.MessageDeduplicationId == msgId.ToString() &&
                r.MessageAttributes["TenantId"].StringValue == "tenant-acme"),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_And_PublishBatchAsync_SerializerMissingRoutingChunksAndCancel_HandledCorrectly()
    {
        var sqs = Substitute.For<IAmazonSQS>();
        sqs.SendMessageBatchAsync(Arg.Any<SendMessageBatchRequest>(), Arg.Any<CancellationToken>())
            .Returns(new SendMessageBatchResponse { Failed = new List<BatchResultErrorEntry>() });

        // Missing serializer -> FailFatal with InvalidOperationException
        var pubNoSer = new AwsSqsBrokerPublisher(sqs, "http://localhost/std");
        var missingSerRes = await pubNoSer.PublishAsync(new MessageEnvelope<string>("x", default), new DispatchContext(CancellationToken.None, 1));
        missingSerRes.Success.Should().BeFalse();
        missingSerRes.ShouldRetry.Should().BeFalse();
        missingSerRes.Error.Should().BeOfType<InvalidOperationException>().Which.Message.Should().Contain("IOutboxSerializer");

        var serializer = Substitute.For<IOutboxSerializer>();
        serializer.Serialize("x").Returns(new byte[] { 1 });
        var publisher = new AwsSqsBrokerPublisher(sqs, serializer, "http://localhost/default");

        // PublishAsync passes MessageType to router; FIFO uses TenantId when CorrelationId null; TenantId attribute added
        var router = Substitute.For<ITenantBrokerRouter>();
        router.ResolveDestination("t-fifo", "http://localhost/default", "order.evt").Returns("http://localhost/t-fifo.fifo");
        (await publisher.PublishAsync(
            new MessageEnvelope<string>("x", new OutboxMessageMetadata(null, null, "order.evt", tenantId: "t-fifo")),
            new DispatchContext(CancellationToken.None, 1, router))).Success.Should().BeTrue();
        router.Received(1).ResolveDestination("t-fifo", "http://localhost/default", "order.evt");
        await sqs.Received(1).SendMessageAsync(Arg.Is<SendMessageRequest>(r =>
            r.MessageGroupId == "t-fifo" &&
            r.MessageAttributes["TenantId"].StringValue == "t-fifo"), Arg.Any<CancellationToken>());

        // PublishBatchAsync null guard, >10 chunking (12 messages -> 10 + 2), and MessageType routed
        Func<Task> nullBatch = async () => await publisher.PublishBatchAsync<string>(null!, new DispatchContext(CancellationToken.None, 1));
        await nullBatch.Should().ThrowExactlyAsync<ArgumentNullException>().WithParameterName("messages");

        var twelve = Enumerable.Range(0, 12)
            .Select(i => new MessageEnvelope<string>("x", new OutboxMessageMetadata($"c-{i}", null, "batch.evt", tenantId: "t-batch")))
            .ToList();
        router.ResolveDestination("t-batch", "http://localhost/default", "batch.evt").Returns("http://localhost/batch");
        var batchRes = await publisher.PublishBatchAsync(twelve, new DispatchContext(CancellationToken.None, 1, router));
        batchRes.Should().HaveCount(12).And.OnlyContain(r => r.Success);
        router.Received(12).ResolveDestination("t-batch", "http://localhost/default", "batch.evt");
        await sqs.Received(1).SendMessageBatchAsync(Arg.Is<SendMessageBatchRequest>(r => r.Entries.Count == 10), Arg.Any<CancellationToken>());
        await sqs.Received(1).SendMessageBatchAsync(Arg.Is<SendMessageBatchRequest>(r => r.Entries.Count == 2), Arg.Any<CancellationToken>());

        // Cancellation returns FailAndRetry without increment
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        sqs.SendMessageAsync(Arg.Any<SendMessageRequest>(), Arg.Any<CancellationToken>()).ThrowsAsync(new OperationCanceledException(cts.Token));
        var cancelRes = await publisher.PublishAsync(new MessageEnvelope<string>("x", default), new DispatchContext(cts.Token, 1));
        cancelRes.ShouldRetry.Should().BeTrue();
        cancelRes.IncrementRetryCount.Should().BeFalse();
    }

    [Fact]
    public async Task PublishRawAsync_NullGuardEncodingXmlBoundariesAttributesFifoChainAndStatusCodes_HandledCorrectly()
    {
        var sqs = Substitute.For<IAmazonSQS>();
        var publisher = new AwsSqsBrokerPublisher(sqs, "http://localhost/std.fifo");

        Func<Task> nullMsg = async () => await publisher.PublishRawAsync(null!, default, new DispatchContext(CancellationToken.None, 1));
        await nullMsg.Should().ThrowExactlyAsync<ArgumentNullException>().WithParameterName("message");

        var msgId = Guid.NewGuid();
        // 1. Empty payload, null MessageType -> empty string routed, metadata overrides, >10 attributes cap + existing key overwrite
        var entries = Enumerable.Range(1, 10).Select(i => new MetadataEntry($"k{i}", $"v{i}"))
            .Concat(new[] { new MetadataEntry("MessageId", "overwritten-id") }).ToArray();
        var msg = new OutboxMessage(msgId, null!, ReadOnlyMemory<byte>.Empty, "msg-corr", "msg-caus", ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null)
        {
            TenantId = "msg-t"
        };
        var meta = new OutboxMessageMetadata("meta-corr", "meta-caus", null, tenantId: "meta-t", entries: entries);
        var router = Substitute.For<ITenantBrokerRouter>();
        router.ResolveDestination("meta-t", "http://localhost/std.fifo", string.Empty).Returns("http://localhost/std.fifo");

        (await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1, router))).Success.Should().BeTrue();
        router.Received(1).ResolveDestination("meta-t", "http://localhost/std.fifo", string.Empty);
        await sqs.Received(1).SendMessageAsync(Arg.Is<SendMessageRequest>(r =>
            r.MessageBody == string.Empty &&
            !r.MessageAttributes.ContainsKey("ContentEncoding") &&
            r.MessageAttributes["MessageId"].StringValue == "overwritten-id" &&
            r.MessageAttributes["CorrelationId"].StringValue == "meta-corr" &&
            r.MessageAttributes["CausationId"].StringValue == "meta-caus" &&
            r.MessageAttributes.Count == 10 &&
            r.MessageGroupId == "msg-corr"), Arg.Any<CancellationToken>());

        // 2. Fallback CausationId -> message.CausationId; FIFO MessageGroupId precedence chain
        var m2 = msg with { MessageType = "evt", CorrelationId = null };
        (await publisher.PublishRawAsync(m2, new OutboxMessageMetadata("meta-corr-only", null, "evt"), new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await sqs.Received(1).SendMessageAsync(Arg.Is<SendMessageRequest>(r =>
            r.MessageAttributes["CausationId"].StringValue == "msg-caus" &&
            r.MessageGroupId == "meta-corr-only"), Arg.Any<CancellationToken>());

        (await publisher.PublishRawAsync(m2, default, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await sqs.Received(1).SendMessageAsync(Arg.Is<SendMessageRequest>(r => r.MessageGroupId == "msg-t"), Arg.Any<CancellationToken>());

        var m3 = m2 with { TenantId = null };
        (await publisher.PublishRawAsync(m3, new OutboxMessageMetadata(null, null, "evt", tenantId: "meta-t-only"), new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await sqs.Received(1).SendMessageAsync(Arg.Is<SendMessageRequest>(r => r.MessageGroupId == "meta-t-only"), Arg.Any<CancellationToken>());

        (await publisher.PublishRawAsync(m3, default, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await sqs.Received(1).SendMessageAsync(Arg.Is<SendMessageRequest>(r => r.MessageGroupId == "evt"), Arg.Any<CancellationToken>());

        var m4 = m3 with { MessageType = "   " };
        (await publisher.PublishRawAsync(m4, default, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await sqs.Received(1).SendMessageAsync(Arg.Is<SendMessageRequest>(r => r.MessageGroupId == "default-group"), Arg.Any<CancellationToken>());

        // 3. Valid XML char boundaries (\t, \n, \r, \u0020, \uD7FF, \uE000, \uFFFD) stay raw; invalid (\x00, \u001F, \uDFFF->invalid UTF-8, \uFFFE, raw [0xFF, 0xFE]) base64-encode
        const string validXml = "\t\n\r \uD7FF\uE000\uFFFD";
        var validMsg = m2 with { Payload = System.Text.Encoding.UTF8.GetBytes(validXml) };
        (await publisher.PublishRawAsync(validMsg, default, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await sqs.Received(1).SendMessageAsync(Arg.Is<SendMessageRequest>(r =>
            r.MessageBody == validXml && !r.MessageAttributes.ContainsKey("ContentEncoding")), Arg.Any<CancellationToken>());

        foreach (var badPayload in new[]
        {
            System.Text.Encoding.UTF8.GetBytes("\x00"),
            System.Text.Encoding.UTF8.GetBytes("\x1F"),
            System.Text.Encoding.UTF8.GetBytes("\uFFFE"),
            new byte[] { 0xFF, 0xFE }
        })
        {
            var expectedB64 = Convert.ToBase64String(badPayload);
            var badMsg = m2 with { Payload = badPayload };
            (await publisher.PublishRawAsync(badMsg, default, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
            await sqs.Received(1).SendMessageAsync(Arg.Is<SendMessageRequest>(r =>
                r.MessageBody == expectedB64 && r.MessageAttributes["ContentEncoding"].StringValue == "base64"), Arg.Any<CancellationToken>());
        }

        // 4. StatusCode handling: BadRequest -> FailFatal; RequestTimeout & StatusCode 0 -> FailAndRetry; Cancellation -> FailAndRetry no increment
        sqs.SendMessageAsync(Arg.Any<SendMessageRequest>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new AmazonSQSException("bad") { StatusCode = System.Net.HttpStatusCode.BadRequest });
        var fatalRes = await publisher.PublishRawAsync(m2, default, new DispatchContext(CancellationToken.None, 1));
        fatalRes.ShouldRetry.Should().BeFalse();
        fatalRes.Error.Should().BeOfType<AmazonSQSException>();

        sqs.SendMessageAsync(Arg.Any<SendMessageRequest>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new AmazonSQSException("timeout") { StatusCode = System.Net.HttpStatusCode.RequestTimeout });
        (await publisher.PublishRawAsync(m2, default, new DispatchContext(CancellationToken.None, 1))).ShouldRetry.Should().BeTrue();

        sqs.SendMessageAsync(Arg.Any<SendMessageRequest>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new AmazonSQSException("zero") { StatusCode = 0 });
        (await publisher.PublishRawAsync(m2, default, new DispatchContext(CancellationToken.None, 1))).ShouldRetry.Should().BeTrue();

        using var cts = new CancellationTokenSource();
        cts.Cancel();
        sqs.SendMessageAsync(Arg.Any<SendMessageRequest>(), Arg.Any<CancellationToken>()).ThrowsAsync(new OperationCanceledException(cts.Token));
        var cancelRaw = await publisher.PublishRawAsync(m2, default, new DispatchContext(cts.Token, 1));
        cancelRaw.ShouldRetry.Should().BeTrue();
        cancelRaw.IncrementRetryCount.Should().BeFalse();
    }
}








