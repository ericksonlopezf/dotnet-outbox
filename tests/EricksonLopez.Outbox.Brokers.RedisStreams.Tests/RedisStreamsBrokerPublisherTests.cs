// Copyright © Erickson Lopez. MIT License.
#pragma warning disable CS0618 // StackExchange.Redis RedisServerException(string) ctor in unit test
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Brokers.RedisStreams;
using EricksonLopez.Outbox.MultiTenancy;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using StackExchange.Redis;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Brokers;

public class RedisStreamsBrokerPublisherTests
{
    [Fact]
    public void Constructor_NullGuards()
    {
        Action act = () => { _ = new RedisStreamsBrokerPublisher(null!); };
        act.Should().Throw<ArgumentNullException>().WithParameterName("redis");
    }

    [Fact]
    public async Task Constructor_CustomMaxStreamLength_PassesToRedis()
    {
        var redis = Substitute.For<IConnectionMultiplexer>();
        var db = Substitute.For<IDatabase>();
        redis.GetDatabase(Arg.Any<int>(), Arg.Any<object>()).Returns(db);

        var publisher = new RedisStreamsBrokerPublisher(redis, maxStreamLength: 500);
        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata("corr", "caus", "type1"));

        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));
        result.Success.Should().BeTrue();

        await db.Received(1).StreamAddAsync(
            "outbox:type1",
            Arg.Any<NameValueEntry[]>(),
            null,
            500,
            true);
    }

    [Fact]
    public async Task PublishAsync_WhenMessageTypeIsNull_FallsBackToTypeName()
    {
        var redis = Substitute.For<IConnectionMultiplexer>();
        var db = Substitute.For<IDatabase>();
        redis.GetDatabase(Arg.Any<int>(), Arg.Any<object>()).Returns(db);

        var publisher = new RedisStreamsBrokerPublisher(redis);
        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, null));

        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));
        result.Success.Should().BeTrue();

        await db.Received(1).StreamAddAsync(
            "outbox:string",
            Arg.Is<NameValueEntry[]>(e =>
                e.Any(x => x.Name == "payload") &&
                e.Any(x => x.Name == "message_type" && x.Value == string.Empty) &&
                !e.Any(x => x.Name == "correlation_id") &&
                !e.Any(x => x.Name == "causation_id")),
            null,
            10000,
            true);
    }

    [Fact]
    public async Task PublishAsync_WithDotsAndUpperCase_FormatsStreamKeyCorrectly()
    {
        var redis = Substitute.For<IConnectionMultiplexer>();
        var db = Substitute.For<IDatabase>();
        redis.GetDatabase(Arg.Any<int>(), Arg.Any<object>()).Returns(db);

        var publisher = new RedisStreamsBrokerPublisher(redis);
        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata("c", "caus", "Order.Payment.Completed.V1"));

        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));
        result.Success.Should().BeTrue();

        await db.Received(1).StreamAddAsync(
            "outbox:order:payment:completed:v1",
            Arg.Any<NameValueEntry[]>(),
            null,
            10000,
            true);
    }

    [Fact]
    public async Task PublishAsync_Should_AddStreamEntryToRedis_WhenMessageIsValid()
    {
        var redis = Substitute.For<IConnectionMultiplexer>();
        var db = Substitute.For<IDatabase>();
        redis.GetDatabase(Arg.Any<int>(), Arg.Any<object>()).Returns(db);

        var publisher = new RedisStreamsBrokerPublisher(redis);

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata("corr", "caus", "type1", new[] { new MetadataEntry("k", "v") }));
        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        await db.Received(1).StreamAddAsync("outbox:type1", Arg.Is<NameValueEntry[]>(e =>
            e.Length > 0 &&
            Enumerable.Any(e, x => x.Name == "correlation_id" && x.Value == "corr") &&
            Enumerable.Any(e, x => x.Name == "causation_id" && x.Value == "caus") &&
            Enumerable.Any(e, x => x.Name == "message_type" && x.Value == "type1") &&
            Enumerable.Any(e, x => x.Name == "k" && x.Value == "v")
        ), null, 10000, true);
    }

    [Fact]
    public async Task PublishAsync_Should_ReturnFailAndRetry_WhenRedisThrowsException()
    {
        var redis = Substitute.For<IConnectionMultiplexer>();
        var db = Substitute.For<IDatabase>();
        redis.GetDatabase(Arg.Any<int>(), Arg.Any<object>()).Returns(db);
        var expectedEx = new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, "Redis offline", null!, CommandStatus.Unknown);
        db.StreamAddAsync(Arg.Any<RedisKey>(), Arg.Any<NameValueEntry[]>(), null, 10000, true).ThrowsAsync(expectedEx);

        var publisher = new RedisStreamsBrokerPublisher(redis);

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, null));
        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
        result.Error.Should().BeSameAs(expectedEx);
    }

    [Fact]
    public async Task PublishBatchAsync_Should_PublishAllMessagesToRedisStream()
    {
        var redis = Substitute.For<IConnectionMultiplexer>();
        var db = Substitute.For<IDatabase>();
        redis.GetDatabase(Arg.Any<int>(), Arg.Any<object>()).Returns(db);

        var publisher = new RedisStreamsBrokerPublisher(redis);

        var msg1 = new MessageEnvelope<string>("data1", new OutboxMessageMetadata("c1", null, "t1"));
        var msg2 = new MessageEnvelope<string>("data2", new OutboxMessageMetadata("c2", null, "t2"));
        var result = await publisher.PublishBatchAsync(new[] { msg1, msg2 }, new DispatchContext(CancellationToken.None, 1));

        result.Count.Should().Be(2);
        result[0].Success.Should().BeTrue();
        result[1].Success.Should().BeTrue();

        await db.Received(1).StreamAddAsync("outbox:t1", Arg.Any<NameValueEntry[]>(), null, 10000, true);
        await db.Received(1).StreamAddAsync("outbox:t2", Arg.Any<NameValueEntry[]>(), null, 10000, true);
    }

    [Fact]
    public async Task PublishRawAsync_Should_AddStreamEntryToRedis_WithRawPayload()
    {
        var redis = Substitute.For<IConnectionMultiplexer>();
        var db = Substitute.For<IDatabase>();
        redis.GetDatabase(Arg.Any<int>(), Arg.Any<object>()).Returns(db);

        var publisher = new RedisStreamsBrokerPublisher(redis);

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", Array.Empty<byte>(), null, null, System.Text.Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var meta = new OutboxMessageMetadata("corr", "caus", "type1", new[] { new MetadataEntry("k", "v") });
        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        await db.Received(1).StreamAddAsync("outbox:alias", Arg.Is<NameValueEntry[]>(e =>
            e.Length > 0 &&
            Enumerable.Any(e, x => x.Name == "correlation_id" && x.Value == "corr") &&
            Enumerable.Any(e, x => x.Name == "causation_id" && x.Value == "caus") &&
            Enumerable.Any(e, x => x.Name == "message_type" && x.Value == "type1") &&
            Enumerable.Any(e, x => x.Name == "k" && x.Value == "v")
        ), null, 10000, true);
    }

    [Fact]
    public async Task PublishRawAsync_Should_ReturnFailAndRetry_WhenRedisThrowsException()
    {
        var redis = Substitute.For<IConnectionMultiplexer>();
        var db = Substitute.For<IDatabase>();
        redis.GetDatabase(Arg.Any<int>(), Arg.Any<object>()).Returns(db);
        var expectedEx = new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, "Redis offline", null!, CommandStatus.Unknown);
        db.StreamAddAsync(Arg.Any<RedisKey>(), Arg.Any<NameValueEntry[]>(), null, 10000, true).ThrowsAsync(expectedEx);

        var publisher = new RedisStreamsBrokerPublisher(redis);

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", Array.Empty<byte>(), null, null, System.Text.Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var meta = new OutboxMessageMetadata(null, null, null);
        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
        result.Error.Should().BeSameAs(expectedEx);
    }

    [Fact]
    public async Task PublishRawAsync_WhenTenantBrokerRouterConfigured_AddsEntryToResolvedTenantStreamKey()
    {
        var redis = Substitute.For<IConnectionMultiplexer>();
        var db = Substitute.For<IDatabase>();
        redis.GetDatabase(Arg.Any<int>(), Arg.Any<object>()).Returns(db);

        var publisher = new RedisStreamsBrokerPublisher(redis);

        var router = Substitute.For<ITenantBrokerRouter>();
        router.ResolveDestination("tenant-acme", "outbox:order:created", "order.created")
            .Returns("outbox:tenant-acme:order:created");

        var msg = new OutboxMessage(
            Guid.NewGuid(),
            "order.created",
            new byte[] { 1, 2 },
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
        await db.Received(1).StreamAddAsync(
            "outbox:tenant-acme:order:created",
            Arg.Is<NameValueEntry[]>(e => Enumerable.Any(e, x => x.Name == "tenant_id" && x.Value == "tenant-acme")),
            null,
            10000,
            true);
    }

    [Fact]
    public async Task PublishAsync_WithSerializerMaxStreamLenRouterCancellationAndFatalErrors_HandledCorrectly()
    {
        var redis = Substitute.For<IConnectionMultiplexer>();
        var db = Substitute.For<IDatabase>();
        redis.GetDatabase(Arg.Any<int>(), Arg.Any<object>()).Returns(db);

        Action nullSer = () => _ = new RedisStreamsBrokerPublisher(redis, (EricksonLopez.Outbox.Serialization.IOutboxSerializer)null!);
        nullSer.Should().Throw<ArgumentNullException>().WithParameterName("serializer");

        // Disabled maxStreamLength (0) sets maxLength=null and useApproximateMaxLength=false
        var serializer = Substitute.For<EricksonLopez.Outbox.Serialization.IOutboxSerializer>();
        serializer.Serialize("hello").Returns(new byte[] { 10, 20 });
        var publisherUnlimited = new RedisStreamsBrokerPublisher(redis, serializer, maxStreamLength: 0);
        publisherUnlimited.BrokerSystemName.Should().Be("redis");

        var router = Substitute.For<ITenantBrokerRouter>();
        router.ResolveDestination("t-1", "outbox:evt:v1", "evt.v1").Returns("outbox:t-1:evt:v1");
        var res = await publisherUnlimited.PublishAsync(
            new MessageEnvelope<string>("hello", new OutboxMessageMetadata("c1", "ca1", "evt.v1", tenantId: "t-1")),
            new DispatchContext(CancellationToken.None, 1, router));
        res.Success.Should().BeTrue();

        await db.Received(1).StreamAddAsync(
            "outbox:t-1:evt:v1",
            Arg.Is<NameValueEntry[]>(e => e.Any(x => x.Name == "payload" && ((byte[])x.Value!).SequenceEqual(new byte[] { 10, 20 }))),
            null,
            null,
            false);

        // Positive maxStreamLength with serializer constructor
        var pubCapped = new RedisStreamsBrokerPublisher(redis, serializer, maxStreamLength: 250);
        (await pubCapped.PublishAsync(new MessageEnvelope<string>("hello", new OutboxMessageMetadata(null, null, "capped")), new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await db.Received(1).StreamAddAsync("outbox:capped", Arg.Any<NameValueEntry[]>(), null, 250, true);

        // Unserialized byte[], custom object (42 -> "42"), and null-ToString() object payloads
        var pubRawTypes = new RedisStreamsBrokerPublisher(redis, maxStreamLength: -5);
        (await pubRawTypes.PublishAsync(new MessageEnvelope<byte[]>([1, 2], new OutboxMessageMetadata(null, null, "bin")), new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        (await pubRawTypes.PublishAsync(new MessageEnvelope<int>(42, new OutboxMessageMetadata(null, null, "num")), new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await db.Received(1).StreamAddAsync(
            "outbox:num",
            Arg.Is<NameValueEntry[]>(e => e.Any(x => x.Name == "payload" && x.Value == "42")),
            null,
            null,
            false);

        (await pubRawTypes.PublishAsync(new MessageEnvelope<NullToStringPayload>(new NullToStringPayload(), new OutboxMessageMetadata(null, null, "nullstr")), new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await db.Received(1).StreamAddAsync(
            "outbox:nullstr",
            Arg.Is<NameValueEntry[]>(e => e.Any(x => x.Name == "payload" && ((byte[])x.Value!).Length == 0)),
            null,
            null,
            false);

        // Whitespace messageType -> ArgumentException -> FailFatal
        var badTypeRes = await pubRawTypes.PublishAsync(new MessageEnvelope<string>("x", new OutboxMessageMetadata(null, null, "   ")), new DispatchContext(CancellationToken.None, 1));
        badTypeRes.Success.Should().BeFalse();
        badTypeRes.ShouldRetry.Should().BeFalse();
        badTypeRes.Error.Should().BeOfType<ArgumentException>().Which.Message.Should().Contain("Redis stream messageType cannot be null or whitespace");

        // Fatal RedisServerException vs non-fatal
        foreach (var err in new[] { "WRONGTYPE Operation", "NOPERM user", "ERR syntax error" })
        {
            db.StreamAddAsync(Arg.Any<RedisKey>(), Arg.Any<NameValueEntry[]>(), null, null, false)
                .ThrowsAsync(new RedisServerException(err));
            var fatalRes = await pubRawTypes.PublishAsync(new MessageEnvelope<string>("x", new OutboxMessageMetadata(null, null, "ok")), new DispatchContext(CancellationToken.None, 1));
            fatalRes.Success.Should().BeFalse();
            fatalRes.ShouldRetry.Should().BeFalse();
            fatalRes.Error.Should().BeOfType<RedisServerException>();
        }

        db.StreamAddAsync(Arg.Any<RedisKey>(), Arg.Any<NameValueEntry[]>(), null, null, false)
            .ThrowsAsync(new RedisServerException("ERR transient server busy"));
        var transientRes = await pubRawTypes.PublishAsync(new MessageEnvelope<string>("x", new OutboxMessageMetadata(null, null, "ok")), new DispatchContext(CancellationToken.None, 1));
        transientRes.Success.Should().BeFalse();
        transientRes.ShouldRetry.Should().BeTrue();

        // Pre-canceled token -> FailAndRetry without increment
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        var cancelRes = await pubRawTypes.PublishAsync(new MessageEnvelope<string>("x", new OutboxMessageMetadata(null, null, "ok")), new DispatchContext(cts.Token, 1));
        cancelRes.Success.Should().BeFalse();
        cancelRes.ShouldRetry.Should().BeTrue();
        cancelRes.IncrementRetryCount.Should().BeFalse();

        Func<Task> nullBatch = async () => await pubRawTypes.PublishBatchAsync<string>(null!, new DispatchContext(CancellationToken.None, 1));
        await nullBatch.Should().ThrowExactlyAsync<ArgumentNullException>().WithParameterName("messages");
    }

    [Fact]
    public async Task PublishRawAsync_NullGuardPrecedenceReservedEntriesCancellationAndFatalErrors_HandledCorrectly()
    {
        var redis = Substitute.For<IConnectionMultiplexer>();
        var db = Substitute.For<IDatabase>();
        redis.GetDatabase(Arg.Any<int>(), Arg.Any<object>()).Returns(db);
        var publisher = new RedisStreamsBrokerPublisher(redis, maxStreamLength: 0);

        Func<Task> nullMsg = async () => await publisher.PublishRawAsync(null!, default, new DispatchContext(CancellationToken.None, 1));
        await nullMsg.Should().ThrowExactlyAsync<ArgumentNullException>().WithParameterName("message");

        // Metadata overrides message TenantId/CompanyId; reserved keys skipped; message_id included
        var msg = new OutboxMessage(Guid.NewGuid(), "order.evt", new byte[] { 5, 6 }, null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null)
        {
            TenantId = "msg-t",
            CompanyId = "msg-c"
        };
        var meta = new OutboxMessageMetadata("c", "ca", null, tenantId: "meta-t", companyId: "meta-c", entries: new[]
        {
            new MetadataEntry("payload", "forged"),
            new MetadataEntry("message_type", "forged"),
            new MetadataEntry("message_id", "forged"),
            new MetadataEntry("custom", "ok")
        });

        (await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await db.Received(1).StreamAddAsync(
            "outbox:order:evt",
            Arg.Is<NameValueEntry[]>(e =>
                e.Count(x => x.Name == "payload") == 1 &&
                e.Count(x => x.Name == "message_type") == 1 &&
                e.Count(x => x.Name == "message_id") == 1 &&
                e.Any(x => x.Name == "message_id" && x.Value == msg.Id.ToString()) &&
                e.Any(x => x.Name == "tenant_id" && x.Value == "meta-t") &&
                e.Any(x => x.Name == "company_id" && x.Value == "meta-c") &&
                e.Any(x => x.Name == "custom" && x.Value == "ok")),
            null,
            null,
            false);

        // Fallback to message.CompanyId when metadata.CompanyId is null
        var msgFallback = msg with { CompanyId = "msg-c-only" };
        (await publisher.PublishRawAsync(msgFallback, default, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await db.Received(1).StreamAddAsync(
            "outbox:order:evt",
            Arg.Is<NameValueEntry[]>(e => e.Any(x => x.Name == "company_id" && x.Value == "msg-c-only")),
            null,
            null,
            false);

        // Whitespace MessageType -> FailFatal
        var badMsg = msg with { MessageType = "   " };
        var badMsgRes = await publisher.PublishRawAsync(badMsg, default, new DispatchContext(CancellationToken.None, 1));
        badMsgRes.ShouldRetry.Should().BeFalse();
        badMsgRes.Error.Should().BeOfType<ArgumentException>().Which.Message.Should().Contain("Redis stream messageType cannot be null or whitespace");

        // Fatal RedisServerException in PublishRawAsync -> FailFatal
        db.StreamAddAsync(Arg.Any<RedisKey>(), Arg.Any<NameValueEntry[]>(), null, null, false)
            .ThrowsAsync(new RedisServerException("WRONGTYPE Key holds wrong kind"));
        var fatalRawRes = await publisher.PublishRawAsync(msg, default, new DispatchContext(CancellationToken.None, 1));
        fatalRawRes.ShouldRetry.Should().BeFalse();
        fatalRawRes.Error.Should().BeOfType<RedisServerException>();

        // Cancellation in PublishRawAsync -> FailAndRetry without increment
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        var cancelRaw = await publisher.PublishRawAsync(msg, default, new DispatchContext(cts.Token, 1));
        cancelRaw.Success.Should().BeFalse();
        cancelRaw.ShouldRetry.Should().BeTrue();
        cancelRaw.IncrementRetryCount.Should().BeFalse();
    }

    private sealed class NullToStringPayload
    {
        public override string? ToString() => null;
    }
}






