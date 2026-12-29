// Copyright © Erickson Lopez. MIT License.
#pragma warning disable CA2012 // NSubstitute generates ValueTasks that aren't awaited in Returns()
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Brokers.Nats;
using EricksonLopez.Outbox.MultiTenancy;
using NATS.Client.Core;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Brokers;

public class NatsBrokerPublisherTests
{
    [Fact]
    public void Constructor_NullGuards()
    {
        Action act = () => { _ = new NatsBrokerPublisher(null!); };
        act.Should().Throw<ArgumentNullException>().WithParameterName("connection");
    }

    [Fact]
    public async Task PublishAsync_WhenMessageTypeIsNull_FallsBackToTypeName()
    {
        var connection = Substitute.For<INatsConnection>();
        var publisher = new NatsBrokerPublisher(connection);

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, null));
        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        await connection.Received(1).PublishAsync(
            "String",
            Arg.Any<MessageEnvelope<string>>(),
            Arg.Is<NatsHeaders>(h =>
                !h.ContainsKey("X-Correlation-Id") &&
                !h.ContainsKey("X-Causation-Id") &&
                h.Count == 0),
            Arg.Any<string>(),
            Arg.Any<INatsSerialize<MessageEnvelope<string>>>(),
            Arg.Any<NatsPubOpts>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_Should_PublishToNats_WhenMessageIsValid()
    {
        var connection = Substitute.For<INatsConnection>();
        var publisher = new NatsBrokerPublisher(connection);

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata("corr", "caus", "type", new[] { new MetadataEntry("k", "v") }));
        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        await connection.Received(1).PublishAsync("type", Arg.Any<MessageEnvelope<string>>(), Arg.Is<NatsHeaders>(h =>
            h.ContainsKey("X-Correlation-Id") && h["X-Correlation-Id"].ToString() == "corr" &&
            h.ContainsKey("X-Causation-Id") && h["X-Causation-Id"].ToString() == "caus" &&
            h.ContainsKey("k") && h["k"].ToString() == "v"
        ), Arg.Any<string>(), Arg.Any<INatsSerialize<MessageEnvelope<string>>>(), Arg.Any<NatsPubOpts>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_Should_PropagateCancellationToken_ToNats()
    {
        var connection = Substitute.For<INatsConnection>();
        var publisher = new NatsBrokerPublisher(connection);

        using var cts = new CancellationTokenSource();
        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata("corr", "caus", "type", null));
        var result = await publisher.PublishAsync(msg, new DispatchContext(cts.Token, 1));

        result.Success.Should().BeTrue();
        await connection.Received(1).PublishAsync(
            "type",
            Arg.Any<MessageEnvelope<string>>(),
            Arg.Any<NatsHeaders>(),
            Arg.Any<string>(),
            Arg.Any<INatsSerialize<MessageEnvelope<string>>>(),
            Arg.Any<NatsPubOpts>(),
            cts.Token);
    }

    [Fact]
    public async Task PublishAsync_Should_ReturnFailAndRetry_WhenConnectionThrowsException()
    {
        var connection = Substitute.For<INatsConnection>();
        var expectedEx = new InvalidOperationException("NATS server unavailable");
        _ = connection.PublishAsync(Arg.Any<string>(), Arg.Any<MessageEnvelope<string>>(), Arg.Any<NatsHeaders>(), Arg.Any<string>(), Arg.Any<INatsSerialize<MessageEnvelope<string>>>(), Arg.Any<NatsPubOpts>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromException(expectedEx));
        var publisher = new NatsBrokerPublisher(connection);

        var msg = new MessageEnvelope<string>("data", new OutboxMessageMetadata(null, null, null));
        var result = await publisher.PublishAsync(msg, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
        result.Error.Should().BeSameAs(expectedEx);
    }

    [Fact]
    public async Task PublishBatchAsync_Should_PublishAllMessagesToNats()
    {
        var connection = Substitute.For<INatsConnection>();
        var publisher = new NatsBrokerPublisher(connection);

        var msg1 = new MessageEnvelope<string>("data1", new OutboxMessageMetadata("c1", null, "t1"));
        var msg2 = new MessageEnvelope<string>("data2", new OutboxMessageMetadata("c2", null, "t2"));
        var result = await publisher.PublishBatchAsync(new[] { msg1, msg2 }, new DispatchContext(CancellationToken.None, 1));

        result.Count.Should().Be(2);
        result[0].Success.Should().BeTrue();
        result[1].Success.Should().BeTrue();

        await connection.Received(1).PublishAsync("t1", Arg.Any<MessageEnvelope<string>>(), Arg.Any<NatsHeaders>(), Arg.Any<string>(), Arg.Any<INatsSerialize<MessageEnvelope<string>>>(), Arg.Any<NatsPubOpts>(), Arg.Any<CancellationToken>());
        await connection.Received(1).PublishAsync("t2", Arg.Any<MessageEnvelope<string>>(), Arg.Any<NatsHeaders>(), Arg.Any<string>(), Arg.Any<INatsSerialize<MessageEnvelope<string>>>(), Arg.Any<NatsPubOpts>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishRawAsync_Should_PublishRawPayloadToNats()
    {
        var connection = Substitute.For<INatsConnection>();
        var publisher = new NatsBrokerPublisher(connection);

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", new byte[] { 1, 2, 3 }, null, null, System.Text.Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var meta = new OutboxMessageMetadata("corr", "caus", "type", new[] { new MetadataEntry("k", "v") });
        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        await connection.Received(1).PublishAsync("alias", Arg.Is<byte[]>(b => b.Length == 3), Arg.Is<NatsHeaders>(h =>
            h.ContainsKey("X-Correlation-Id") && h["X-Correlation-Id"].ToString() == "corr" &&
            h.ContainsKey("X-Causation-Id") && h["X-Causation-Id"].ToString() == "caus" &&
            h.ContainsKey("k") && h["k"].ToString() == "v"
        ), Arg.Any<string>(), Arg.Any<INatsSerialize<byte[]>>(), Arg.Any<NatsPubOpts>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishRawAsync_Should_ReturnFailAndRetry_WhenConnectionThrowsException()
    {
        var connection = Substitute.For<INatsConnection>();
        var expectedEx = new InvalidOperationException("NATS server unavailable");
        _ = connection.PublishAsync(Arg.Any<string>(), Arg.Any<byte[]>(), Arg.Any<NatsHeaders>(), Arg.Any<string>(), Arg.Any<INatsSerialize<byte[]>>(), Arg.Any<NatsPubOpts>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromException(expectedEx));

        var publisher = new NatsBrokerPublisher(connection);

        var msg = new OutboxMessage(Guid.NewGuid(), "alias", Array.Empty<byte>(), null, null, System.Text.Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var meta = new OutboxMessageMetadata(null, null, null);
        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
        result.Error.Should().BeSameAs(expectedEx);
    }

    [Fact]
    public async Task PublishRawAsync_WhenTenantBrokerRouterConfigured_PublishesToResolvedTenantSubject()
    {
        var connection = Substitute.For<INatsConnection>();
        var publisher = new NatsBrokerPublisher(connection);

        var router = Substitute.For<ITenantBrokerRouter>();
        router.ResolveDestination("tenant-acme", "order.created", "order.created")
            .Returns("tenants.tenant-acme.order.created");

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
        await connection.Received(1).PublishAsync(
            "tenants.tenant-acme.order.created",
            Arg.Is<byte[]>(b => b.Length == 3),
            Arg.Is<NatsHeaders>(h => h["X-Tenant-Id"].ToString() == "tenant-acme"),
            Arg.Any<string>(),
            Arg.Any<INatsSerialize<byte[]>>(),
            Arg.Any<NatsPubOpts>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_WithSerializerRouterValidationAndCancellation_HandledCorrectly()
    {
        var connection = Substitute.For<INatsConnection>();
        Action nullSer = () => _ = new NatsBrokerPublisher(connection, null!);
        nullSer.Should().Throw<ArgumentNullException>().WithParameterName("serializer");

        var serializer = Substitute.For<EricksonLopez.Outbox.Serialization.IOutboxSerializer>();
        serializer.Serialize("hello").Returns(new byte[] { 7, 8, 9 });
        var publisher = new NatsBrokerPublisher(connection, serializer);
        publisher.BrokerSystemName.Should().Be("nats");

        var router = Substitute.For<ITenantBrokerRouter>();
        router.ResolveDestination("t-1", "custom.evt", "custom.evt").Returns("t-1.custom.evt");

        var res = await publisher.PublishAsync(
            new MessageEnvelope<string>("hello", new OutboxMessageMetadata("c1", "ca1", "custom.evt", tenantId: "t-1")),
            new DispatchContext(CancellationToken.None, 1, router));
        res.Success.Should().BeTrue();
        await connection.Received(1).PublishAsync(
            "t-1.custom.evt",
            Arg.Is<byte[]>(b => b.Length == 3 && b[0] == 7),
            Arg.Is<NatsHeaders>(h => h["X-Correlation-Id"].ToString() == "c1" && h["X-Causation-Id"].ToString() == "ca1"),
            Arg.Any<string>(),
            Arg.Any<INatsSerialize<byte[]>>(),
            Arg.Any<NatsPubOpts>(),
            Arg.Any<CancellationToken>());

        // Invalid subjects return FailFatal with explicit ArgumentException error
        var wsRes = await publisher.PublishAsync(
            new MessageEnvelope<string>("hello", new OutboxMessageMetadata(null, null, "   ")),
            new DispatchContext(CancellationToken.None, 1));
        wsRes.Success.Should().BeFalse();
        wsRes.ShouldRetry.Should().BeFalse();
        wsRes.Error.Should().BeOfType<ArgumentException>().Which.Message.Should().Contain("NATS subject cannot be null or whitespace");

        foreach (var badSubject in new[] { "bad subject", "bad\tsubject", "bad*subject", "bad>subject" })
        {
            var badRes = await publisher.PublishAsync(
                new MessageEnvelope<string>("hello", new OutboxMessageMetadata(null, null, badSubject)),
                new DispatchContext(CancellationToken.None, 1));
            badRes.Success.Should().BeFalse();
            badRes.ShouldRetry.Should().BeFalse();
            badRes.Error.Should().BeOfType<ArgumentException>().Which.Message.Should().Contain("Invalid NATS publish subject").And.Contain(badSubject);
        }

        // Cancellation returns FailAndRetry without increment
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        _ = connection.PublishAsync(Arg.Any<string>(), Arg.Any<byte[]>(), Arg.Any<NatsHeaders>(), Arg.Any<string>(), Arg.Any<INatsSerialize<byte[]>>(), Arg.Any<NatsPubOpts>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromException(new OperationCanceledException(cts.Token)));
        var cancelRes = await publisher.PublishAsync(
            new MessageEnvelope<string>("hello", new OutboxMessageMetadata(null, null, "ok.evt")),
            new DispatchContext(cts.Token, 1));
        cancelRes.Success.Should().BeFalse();
        cancelRes.ShouldRetry.Should().BeTrue();
        cancelRes.IncrementRetryCount.Should().BeFalse();

        Func<Task> nullBatch = async () => await publisher.PublishBatchAsync<string>(null!, new DispatchContext(CancellationToken.None, 1));
        await nullBatch.Should().ThrowExactlyAsync<ArgumentNullException>().WithParameterName("messages");
    }

    [Fact]
    public async Task PublishRawAsync_MetadataPrecedenceMemorySlicesCancellationAndValidation_HandledCorrectly()
    {
        var connection = Substitute.For<INatsConnection>();
        var publisher = new NatsBrokerPublisher(connection);

        Func<Task> nullMsg = async () => await publisher.PublishRawAsync(null!, default, new DispatchContext(CancellationToken.None, 1));
        await nullMsg.Should().ThrowExactlyAsync<ArgumentNullException>().WithParameterName("message");

        // 1. Metadata overrides message TenantId/CompanyId; non-array-backed Memory copied cleanly
        using var memOwner = new CustomNatsMemoryManager([11, 22, 33]);
        var msg = new OutboxMessage(Guid.NewGuid(), "order.evt", memOwner.Memory, null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null)
        {
            TenantId = "msg-t",
            CompanyId = "msg-c"
        };
        var meta = new OutboxMessageMetadata("corr-1", "caus-1", null, tenantId: "meta-t", companyId: "meta-c");

        (await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await connection.Received(1).PublishAsync(
            "order.evt",
            Arg.Is<byte[]>(b => b.Length == 3 && b[0] == 11 && b[2] == 33),
            Arg.Is<NatsHeaders>(h =>
                h["Nats-Msg-Id"].ToString() == msg.Id.ToString() &&
                h["X-Message-Type"].ToString() == "order.evt" &&
                h["X-Tenant-Id"].ToString() == "meta-t" &&
                h["X-Company-Id"].ToString() == "meta-c"),
            Arg.Any<string>(),
            Arg.Any<INatsSerialize<byte[]>>(),
            Arg.Any<NatsPubOpts>(),
            Arg.Any<CancellationToken>());

        // 2. Fallback to message.CompanyId and sliced array Memory
        var sliceBuf = new byte[] { 99, 44, 55, 99 };
        var msg2 = new OutboxMessage(Guid.NewGuid(), "order.evt2", new ReadOnlyMemory<byte>(sliceBuf, 1, 2), null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null)
        {
            CompanyId = "msg-c2"
        };
        (await publisher.PublishRawAsync(msg2, default, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await connection.Received(1).PublishAsync(
            "order.evt2",
            Arg.Is<byte[]>(b => b.Length == 2 && b[0] == 44 && b[1] == 55),
            Arg.Is<NatsHeaders>(h => h["X-Company-Id"].ToString() == "msg-c2"),
            Arg.Any<string>(),
            Arg.Any<INatsSerialize<byte[]>>(),
            Arg.Any<NatsPubOpts>(),
            Arg.Any<CancellationToken>());

        // 2b. Full zero-offset/full-length array Memory reuses underlying array without copying; prefix slice copies
        byte[]? capturedExact = null;
        byte[]? capturedPrefix = null;
        _ = connection.PublishAsync(
                Arg.Any<string>(),
                Arg.Any<byte[]>(),
                Arg.Any<NatsHeaders>(),
                Arg.Any<string>(),
                Arg.Any<INatsSerialize<byte[]>>(),
                Arg.Any<NatsPubOpts>(),
                Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                var subjectArg = ci.ArgAt<string>(0);
                var dataArg = ci.ArgAt<byte[]>(1);
                if (subjectArg == "order.exact") capturedExact = dataArg;
                if (subjectArg == "order.prefix") capturedPrefix = dataArg;
                return ValueTask.CompletedTask;
            });

        var exactBuf = new byte[] { 7, 8, 9 };
        var msgExact = msg2 with { MessageType = "order.exact", Payload = new ReadOnlyMemory<byte>(exactBuf) };
        (await publisher.PublishRawAsync(msgExact, default, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        ReferenceEquals(capturedExact, exactBuf).Should().BeTrue();

        var prefixSrc = new byte[] { 1, 2, 3 };
        var msgPrefix = msg2 with { MessageType = "order.prefix", Payload = new ReadOnlyMemory<byte>(prefixSrc, 0, 2) };
        (await publisher.PublishRawAsync(msgPrefix, default, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        ReferenceEquals(capturedPrefix, prefixSrc).Should().BeFalse();
        capturedPrefix.Should().Equal(1, 2);

        // 3. Invalid subject in PublishRawAsync returns FailFatal
        var badRaw = msg with { MessageType = "bad*subject" };
        var badRawRes = await publisher.PublishRawAsync(badRaw, default, new DispatchContext(CancellationToken.None, 1));
        badRawRes.Success.Should().BeFalse();
        badRawRes.ShouldRetry.Should().BeFalse();
        badRawRes.Error.Should().BeOfType<ArgumentException>().Which.Message.Should().Contain("Invalid NATS publish subject");

        // 4. Cancellation in PublishRawAsync returns FailAndRetry without increment
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        _ = connection.PublishAsync(Arg.Any<string>(), Arg.Any<byte[]>(), Arg.Any<NatsHeaders>(), Arg.Any<string>(), Arg.Any<INatsSerialize<byte[]>>(), Arg.Any<NatsPubOpts>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromException(new OperationCanceledException(cts.Token)));
        var cancelRaw = await publisher.PublishRawAsync(msg, default, new DispatchContext(cts.Token, 1));
        cancelRaw.Success.Should().BeFalse();
        cancelRaw.ShouldRetry.Should().BeTrue();
        cancelRaw.IncrementRetryCount.Should().BeFalse();
    }

    private sealed class CustomNatsMemoryManager(byte[] data) : System.Buffers.MemoryManager<byte>
    {
        public override Span<byte> GetSpan() => data;
        public override System.Buffers.MemoryHandle Pin(int elementIndex = 0) => throw new NotSupportedException();
        public override void Unpin() { }
        protected override void Dispose(bool disposing) { }
    }
}





