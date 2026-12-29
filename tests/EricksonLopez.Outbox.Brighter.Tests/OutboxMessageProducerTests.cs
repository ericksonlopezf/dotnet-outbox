// Copyright © Erickson Lopez. MIT License.
using System;
using System.Diagnostics;
using System.Linq;
using System.Net.Mime;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Brighter;
using EricksonLopez.Outbox.Diagnostics;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Serialization;
using EricksonLopez.Outbox.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NSubstitute;
using Paramore.Brighter;
using Xunit;

namespace EricksonLopez.Outbox.Brighter.Tests;

public sealed class OutboxMessageProducerTests
{
    [Fact]
    public void Constructor_NullOutbox_ThrowsArgumentNullException()
    {
        var act = () => new OutboxMessageProducer(null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("outbox");

        var act2 = () => new OutboxMessageProducer(null!, Substitute.For<IOutboxTransactionContext>());
        act2.Should().Throw<ArgumentNullException>().WithParameterName("outbox");
    }

    [Fact]
    public void Properties_SetAndGet_Correctly()
    {
        var outbox = Substitute.For<IOutbox>();
        var producer = new OutboxMessageProducer(outbox);

        var requestContext = Substitute.For<IRequestContext>();
        producer.RequestContext = requestContext;
        producer.RequestContext.Should().BeSameAs(requestContext);

        var publication = new Publication { Topic = new RoutingKey("custom-topic") };
        producer.Publication = publication;
        producer.Publication.Should().BeSameAs(publication);

        var actNullPub = () => producer.Publication = null!;
        actNullPub.Should().Throw<ArgumentNullException>().WithParameterName("value");

        using var activity = new Activity("test");
        producer.Span = activity;
        producer.Span.Should().BeSameAs(activity);

        var scheduler = Substitute.For<IAmAMessageScheduler>();
        producer.Scheduler = scheduler;
        producer.Scheduler.Should().BeSameAs(scheduler);
    }

    [Fact]
    public async Task SendAsync_NullMessage_ThrowsArgumentNullException()
    {
        var outbox = Substitute.For<IOutbox>();
        var producer = new OutboxMessageProducer(outbox);

        var act = () => producer.SendAsync(null!);
        (await act.Should().ThrowAsync<ArgumentNullException>()).WithParameterName("message");
    }

    [Fact]
    public async Task SendAsync_WithTransactionContext_StoresInOutboxWithTopicCorrelationPartitionAndBagHeaders()
    {
        var outbox = Substitute.For<IOutbox>();
        var txContext = Substitute.For<IOutboxTransactionContext>();
        var producer = new OutboxMessageProducer(outbox, txContext);
        using var cts = new CancellationTokenSource();

        var msgId = Guid.NewGuid().ToString();
        var header = new MessageHeader(
            messageId: new Id(msgId),
            topic: new RoutingKey("orders.created"),
            messageType: MessageType.MT_EVENT,
            correlationId: new Id("corr-brighter-1"),
            replyTo: new RoutingKey("orders.replies"),
            contentType: new ContentType("application/json"),
            partitionKey: new PartitionKey("partition-42"));
        header.Bag["x-custom-bag"] = "bag-val";
        header.Bag["x-tenant-id"] = "tenant-alpha";
        header.Bag["tenant-id"] = "tenant-ignored";
        header.Bag["x-company-id"] = "company-alpha";
        header.Bag["company-id"] = "company-ignored";
        header.Bag[""] = "empty-key";
        header.Bag["null-val"] = null!;

        var payloadBytes = Encoding.UTF8.GetBytes("{\"id\":\"brighter-1\"}");
        var message = new Message(header, new MessageBody(payloadBytes));

        await producer.SendAsync(message, cts.Token);

        await outbox.Received(1).StoreAsync(
            payloadBytes,
            txContext,
            Arg.Is<OutboxMessageMetadata>(m =>
                m.MessageType == "orders.created" &&
                m.CorrelationId == "corr-brighter-1" &&
                m.TenantId == "tenant-alpha" &&
                m.CompanyId == "company-alpha" &&
                m.GetValue("brighter.topic") == "orders.created" &&
                m.GetValue("brighter.message_type") == nameof(MessageType.MT_EVENT) &&
                m.GetValue("brighter.message_id") == msgId &&
                m.GetValue("content-type") == "application/json" &&
                m.GetValue("partition-key") == "partition-42" &&
                m.GetValue("reply-to") == "orders.replies" &&
                m.GetValue("x-custom-bag") == "bag-val" &&
                m.GetValue("") == null &&
                m.GetValue("null-val") == null),
            null,
            cts.Token);
    }

    [Fact]
    public async Task SendAsync_WithRepositoryAndAmbientTransaction_PreservesExactMessageIdAndRawBytesWithoutDoubleSerialization()
    {
        var repository = new FakeOutboxRepository();
        var resolver = new InMemoryMessageTypeResolver([]);
        var serializer = new DefaultOutboxJsonSerializer();
        var runtimeOptions = Options.Create(new OutboxRuntimeOptions { ThrowOnUnregisteredType = true });
        var defaultOutbox = new DefaultOutbox(repository, serializer, resolver, runtimeOptions, new OutboxMetrics());
        var accessor = new AmbientOutboxTransactionContextAccessor();
        var txContext = Substitute.For<IOutboxTransactionContext>();

        var producer = new OutboxMessageProducer(defaultOutbox, accessor, repository);
        producer.Publication = new Publication { Topic = new RoutingKey("fallback.publication.topic") };

        var expectedGuid = Guid.NewGuid();
        var rawJsonBytes = Encoding.UTF8.GetBytes("{\"orderId\":777}");
        var header = new MessageHeader(new Id(expectedGuid.ToString()), RoutingKey.Empty, MessageType.MT_COMMAND);
        header.Bag["trace-bag"] = 12345;
        var message = new Message(header, new MessageBody(rawJsonBytes));

        using (accessor.BeginScope(txContext))
        {
            await producer.SendAsync(message);
        }

        repository.Inner.GetPending().Should().ContainSingle();
        var stored = repository.Inner.GetPending()[0];
        stored.Id.Should().Be(expectedGuid);
        stored.MessageType.Should().Be("fallback.publication.topic");
        stored.Payload.ToArray().Should().Equal(rawJsonBytes);
        stored.Status.Should().Be(OutboxMessageStatus.Pending);
        stored.RetryCount.Should().Be(0);
        stored.Error.Should().BeNull();
        stored.ProcessedAt.Should().BeNull();
        stored.DeliverAt.Should().BeNull();
        stored.CorrelationId.Should().BeNull();
        var headersJson = Encoding.UTF8.GetString(stored.Headers.Span);
        headersJson.Should().Contain("\"trace-bag\":\"12345\"");
        headersJson.Should().EndWith("}");
        using var parsedDoc = System.Text.Json.JsonDocument.Parse(stored.Headers);
        parsedDoc.RootElement.GetProperty("trace-bag").GetString().Should().Be("12345");
    }

    [Fact]
    public async Task SendWithDelayAsync_WithFakeTimeProviderAndRepository_ComputesExactTimestampsAndFallbacks()
    {
        var repository = new FakeOutboxRepository();
        var outbox = Substitute.For<IOutbox>();
        var txContext = Substitute.For<IOutboxTransactionContext>();
        var fixedNow = new DateTimeOffset(2026, 12, 18, 10, 0, 0, TimeSpan.Zero);
        var fakeTime = new FixedTimeProvider(fixedNow);

        var producer = new OutboxMessageProducer(outbox, null, repository, fakeTime, txContext);
        var header = new MessageHeader(Id.Empty, RoutingKey.Empty, MessageType.MT_EVENT);
        header.Bag["tenant-id"] = "t-fallback";
        header.Bag["company-id"] = "c-fallback";
        var msg = new Message(header, new MessageBody(new ReadOnlyMemory<byte>([1, 2, 3])));

        await producer.SendWithDelayAsync(msg, TimeSpan.FromMinutes(7));

        var pending = repository.Inner.GetPending();
        pending.Should().ContainSingle();
        var stored = pending[0];
        stored.Id.Should().NotBe(Guid.Empty);
        stored.MessageType.Should().Be("brighter.message");
        stored.CreatedAt.Should().Be(fixedNow);
        stored.DeliverAt.Should().Be(fixedNow.AddMinutes(7));
        stored.TenantId.Should().Be("t-fallback");
        stored.CompanyId.Should().Be("c-fallback");
        using var doc = System.Text.Json.JsonDocument.Parse(stored.Headers);
        doc.RootElement.GetProperty("content-type").GetString().Should().Be("application/json; charset=utf-8");
        doc.RootElement.TryGetProperty("brighter.message_id", out _).Should().BeFalse();
    }

    [Fact]
    public async Task SendAsync_WithNonArrayBackedMemoryBody_ExtractsBytesCorrectly()
    {
        var outbox = Substitute.For<IOutbox>();
        var txContext = Substitute.For<IOutboxTransactionContext>();
        var producer = new OutboxMessageProducer(outbox, txContext);

        using var owner = new CustomMemoryManager([5, 6, 7, 8]);
        var msg = new Message(
            new MessageHeader(new Id(Guid.NewGuid().ToString()), new RoutingKey("mem.topic"), MessageType.MT_EVENT),
            new MessageBody(owner.Memory));

        await producer.SendAsync(msg);

        await outbox.Received(1).StoreAsync(
            Arg.Is<byte[]>(b => b.SequenceEqual(new byte[] { 5, 6, 7, 8 })),
            txContext,
            Arg.Any<OutboxMessageMetadata>(),
            null,
            Arg.Any<CancellationToken>());
    }

    private sealed class FixedTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => utcNow;
    }

    private sealed class CustomMemoryManager(byte[] data) : System.Buffers.MemoryManager<byte>
    {
        public override Span<byte> GetSpan() => data;
        public override System.Buffers.MemoryHandle Pin(int elementIndex = 0) => throw new NotSupportedException();
        public override void Unpin() { }
        protected override void Dispose(bool disposing) { }
    }

    [Fact]
    public async Task SendAsync_WithSlicedMemoryBody_ExtractsExactSliceBytes()
    {
        var outbox = Substitute.For<IOutbox>();
        var txContext = Substitute.For<IOutboxTransactionContext>();
        var producer = new OutboxMessageProducer(outbox, txContext);

        var fullBuffer = new byte[] { 99, 10, 20, 30, 99 };
        var slice = new ReadOnlyMemory<byte>(fullBuffer, 1, 3);
        var message = new Message(
            new MessageHeader(new Id(Guid.NewGuid().ToString()), new RoutingKey("test.topic"), MessageType.MT_EVENT),
            new MessageBody(slice));

        await producer.SendAsync(message, CancellationToken.None);

        await outbox.Received(1).StoreAsync(
            Arg.Is<byte[]>(b => b.SequenceEqual(new byte[] { 10, 20, 30 })),
            txContext,
            Arg.Is<OutboxMessageMetadata>(m => m.MessageType == "test.topic"),
            null,
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task SendAsync_WithZeroOffsetSubarrayMemoryBody_ExtractsExactSliceBytes()
    {
        var outbox = Substitute.For<IOutbox>();
        var txContext = Substitute.For<IOutboxTransactionContext>();
        var producer = new OutboxMessageProducer(outbox, txContext);

        var fullBuffer = new byte[] { 10, 20, 30, 99, 99 };
        var slice = new ReadOnlyMemory<byte>(fullBuffer, 0, 3);
        var message = new Message(
            new MessageHeader(new Id(Guid.NewGuid().ToString()), new RoutingKey("test.topic"), MessageType.MT_EVENT),
            new MessageBody(slice));

        await producer.SendAsync(message, CancellationToken.None);

        await outbox.Received(1).StoreAsync(
            Arg.Is<byte[]>(b => b.SequenceEqual(new byte[] { 10, 20, 30 })),
            txContext,
            Arg.Is<OutboxMessageMetadata>(m => m.MessageType == "test.topic"),
            null,
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task SendAsync_WithNullOrEmptyBody_StoresHeaderOnlyMessageWithEmptyPayload()
    {
        var outbox = Substitute.For<IOutbox>();
        var txContext = Substitute.For<IOutboxTransactionContext>();
        var producer = new OutboxMessageProducer(outbox, txContext);

        var emptyMessage = new Message(
            new MessageHeader(new Id(Guid.NewGuid().ToString()), new RoutingKey("test.topic"), MessageType.MT_EVENT),
            new MessageBody(Array.Empty<byte>()));

        await producer.SendAsync(emptyMessage, CancellationToken.None);

        var nullBodyMessage = new Message(
            new MessageHeader(new Id(Guid.NewGuid().ToString()), new RoutingKey("test.topic"), MessageType.MT_EVENT),
            null!);

        await producer.SendAsync(nullBodyMessage, CancellationToken.None);

        await outbox.Received(2).StoreAsync(
            Arg.Is<byte[]>(b => b.Length == 0),
            txContext,
            Arg.Is<OutboxMessageMetadata>(m => m.MessageType == "test.topic"),
            null,
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task SendAsync_WithoutTransactionContext_ThrowsInvalidOperationException()
    {
        var outbox = Substitute.For<IOutbox>();
        var producer = new OutboxMessageProducer(outbox, transactionContext: null);

        var payloadBytes = Encoding.UTF8.GetBytes("{\"id\":\"brighter-1\"}");
        var message = new Message(
            new MessageHeader(new Id(Guid.NewGuid().ToString()), new RoutingKey("test.topic"), MessageType.MT_EVENT),
            new MessageBody(payloadBytes));

        Func<Task> act = async () => await producer.SendAsync(message, CancellationToken.None);

        (await act.Should().ThrowExactlyAsync<InvalidOperationException>())
            .WithMessage($"*{message.Id}*");
        outbox.ReceivedCalls().Should().BeEmpty();
    }

    [Fact]
    public async Task SendWithDelayAsync_NullMessage_ThrowsArgumentNullException()
    {
        var outbox = Substitute.For<IOutbox>();
        var producer = new OutboxMessageProducer(outbox);

        var act = () => { _ = producer.SendWithDelayAsync(null!); };
        act.Should().Throw<ArgumentNullException>().WithParameterName("message");
    }

    [Fact]
    public async Task SendWithDelayAsync_NegativeDelay_ThrowsArgumentOutOfRangeException()
    {
        var outbox = Substitute.For<IOutbox>();
        var txContext = Substitute.For<IOutboxTransactionContext>();
        var producer = new OutboxMessageProducer(outbox, txContext);
        var message = new Message(
            new MessageHeader(new Id(Guid.NewGuid().ToString()), new RoutingKey("test.topic"), MessageType.MT_EVENT),
            new MessageBody(Encoding.UTF8.GetBytes("{}")));

        Func<Task> act = async () => await producer.SendWithDelayAsync(message, TimeSpan.FromSeconds(-1));
        (await act.Should().ThrowExactlyAsync<ArgumentOutOfRangeException>())
            .WithParameterName("delay")
            .WithMessage("*Delay cannot be negative*");
    }

    [Fact]
    public async Task SendWithDelayAsync_WithDelayAndTransaction_StoresWithDeliverAt()
    {
        var outbox = Substitute.For<IOutbox>();
        var txContext = Substitute.For<IOutboxTransactionContext>();
        var producer = new OutboxMessageProducer(outbox, txContext);

        var payloadBytes = Encoding.UTF8.GetBytes("{\"id\":\"brighter-delayed\"}");
        var message = new Message(
            new MessageHeader(new Id(Guid.NewGuid().ToString()), new RoutingKey("test.topic"), MessageType.MT_EVENT),
            new MessageBody(payloadBytes));

        using var cts = new CancellationTokenSource();
        var delay = TimeSpan.FromMinutes(5);

        await producer.SendWithDelayAsync(message, delay, cts.Token);

        await outbox.Received(1).StoreAsync(
            payloadBytes,
            txContext,
            Arg.Is<OutboxMessageMetadata>(m => m.MessageType == "test.topic"),
            Arg.Is<DateTimeOffset?>(d => d.HasValue),
            cts.Token);
    }

    [Fact]
    public async Task SendWithDelayAsync_WithoutDelayAndTransaction_StoresWithoutDeliverAt()
    {
        var outbox = Substitute.For<IOutbox>();
        var txContext = Substitute.For<IOutboxTransactionContext>();
        var producer = new OutboxMessageProducer(outbox, txContext);

        var payloadBytes = Encoding.UTF8.GetBytes("{\"id\":\"brighter-nodelay\"}");
        var message = new Message(
            new MessageHeader(new Id(Guid.NewGuid().ToString()), new RoutingKey("test.topic"), MessageType.MT_EVENT),
            new MessageBody(payloadBytes));

        using var cts = new CancellationTokenSource();

        await producer.SendWithDelayAsync(message, null, cts.Token);

        await outbox.Received(1).StoreAsync(
            payloadBytes,
            txContext,
            Arg.Is<OutboxMessageMetadata>(m => m.MessageType == "test.topic"),
            null,
            cts.Token);
    }

    [Fact]
    public async Task SendWithDelayAsync_WithZeroDelay_StoresWithoutDeliverAt()
    {
        var outbox = Substitute.For<IOutbox>();
        var txContext = Substitute.For<IOutboxTransactionContext>();
        var producer = new OutboxMessageProducer(outbox, txContext);

        var payloadBytes = Encoding.UTF8.GetBytes("{\"id\":\"brighter-zerodelay\"}");
        var message = new Message(
            new MessageHeader(new Id(Guid.NewGuid().ToString()), new RoutingKey("test.topic"), MessageType.MT_EVENT),
            new MessageBody(payloadBytes));

        using var cts = new CancellationTokenSource();

        await producer.SendWithDelayAsync(message, TimeSpan.Zero, cts.Token);

        await outbox.Received(1).StoreAsync(
            payloadBytes,
            txContext,
            Arg.Is<OutboxMessageMetadata>(m => m.MessageType == "test.topic"),
            null,
            cts.Token);
    }

    [Fact]
    public async Task SendWithDelayAsync_WithoutTransaction_ThrowsInvalidOperationException()
    {
        var outbox = Substitute.For<IOutbox>();
        var producer = new OutboxMessageProducer(outbox, transactionContext: null);

        var payloadBytes = Encoding.UTF8.GetBytes("{\"id\":\"brighter-1\"}");
        var message = new Message(
            new MessageHeader(new Id(Guid.NewGuid().ToString()), new RoutingKey("test.topic"), MessageType.MT_EVENT),
            new MessageBody(payloadBytes));

        Func<Task> act = async () => await producer.SendWithDelayAsync(message, TimeSpan.FromSeconds(10), CancellationToken.None);

        await act.Should().ThrowExactlyAsync<InvalidOperationException>();
        outbox.ReceivedCalls().Should().BeEmpty();
    }

    [Fact]
    public async Task Dispose_And_DisposeAsync_ExecuteCleanly()
    {
        var outbox = Substitute.For<IOutbox>();
        var producer = new OutboxMessageProducer(outbox);

        producer.Dispose();
        await producer.DisposeAsync();
    }

    [Fact]
    public void AddOutboxBrighterProducer_NullServices_ThrowsArgumentNullException()
    {
        Action act = () => BrighterOutboxServiceCollectionExtensions.AddOutboxBrighterProducer(null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("services");
    }

    [Fact]
    public async Task AddOutboxBrighterProducer_RegistersServiceAndFlowsAmbientTransaction()
    {
        var outbox = Substitute.For<IOutbox>();
        var txContext = Substitute.For<IOutboxTransactionContext>();

        var services = new ServiceCollection();
        services.AddScoped(_ => outbox);
        services.AddOutboxBrighterProducer();

        using var sp = services.BuildServiceProvider();
        using var scope = sp.CreateScope();
        var producer = scope.ServiceProvider.GetService<IAmAMessageProducerAsync>();

        producer.Should().NotBeNull();
        producer.Should().BeOfType<OutboxMessageProducer>();

        var accessor = scope.ServiceProvider.GetRequiredService<IOutboxTransactionContextAccessor>();
        var message = new Message(
            new MessageHeader(new Id(Guid.NewGuid().ToString()), new RoutingKey("ambient.topic"), MessageType.MT_EVENT),
            new MessageBody(Encoding.UTF8.GetBytes("{\"ok\":true}")));

        using (accessor.BeginScope(txContext))
        {
            await producer!.SendAsync(message);
        }

        await outbox.Received(1).StoreAsync(
            Arg.Any<byte[]>(),
            txContext,
            Arg.Is<OutboxMessageMetadata>(m => m.MessageType == "ambient.topic"),
            null,
            Arg.Any<CancellationToken>());
    }
}
