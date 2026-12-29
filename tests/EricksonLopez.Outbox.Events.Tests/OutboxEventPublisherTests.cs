// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Events.Envelopes;
using EricksonLopez.Events.Identifiers;
using EricksonLopez.Events.Metadata;
using EricksonLopez.Outbox.Contracts;
using EricksonLopez.Outbox.Diagnostics;
using EricksonLopez.Outbox.Events;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Serialization;
using EricksonLopez.Outbox.Testing;
using Microsoft.Extensions.Options;
using NSubstitute;
using Xunit;
using EventId = EricksonLopez.Events.Identifiers.EventId;

namespace EricksonLopez.Outbox.Events.Tests;

[Trait("Category", "Unit")]
public sealed class OutboxEventPublisherTests
{
    private readonly IOutbox _outbox = Substitute.For<IOutbox>();
    private readonly IOutboxTransactionProvider _transactionProvider = Substitute.For<IOutboxTransactionProvider>();
    private readonly IOutboxTransactionContext _txContext = Substitute.For<IOutboxTransactionContext>();

    [OutboxMessage("orders.placed.v1")]
    private sealed record OrderPlacedEvent(string OrderId, decimal Amount) : IIntegrationEvent
    {
        public EventId Id { get; init; } = EventId.New();
        public DateTimeOffset OccurredAt { get; init; } = DateTimeOffset.UtcNow;
    }

    private sealed record UnregisteredOrderEvent(string OrderId) : IIntegrationEvent
    {
        public EventId Id { get; init; } = EventId.New();
        public DateTimeOffset OccurredAt { get; init; } = DateTimeOffset.UtcNow;
    }

    [Fact]
    public void Constructor_WhenOutboxNull_ThrowsArgumentNullException()
    {
        var act = () => new OutboxEventPublisher(null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("outbox");
    }

    [Fact]
    public async Task Constructor_WhenTransactionProviderOmitted_UsesNullTransactionProvider_AndThrowsOnPublish()
    {
        var sut = new OutboxEventPublisher(_outbox);
        var evt = new OrderPlacedEvent("ORD-DEFAULT", 50.0m);

        Func<Task> act = async () => await sut.PublishAsync(evt);

        var thrown = await act.Should().ThrowExactlyAsync<InvalidOperationException>();
        thrown.WithMessage($"Cannot store event '{nameof(OrderPlacedEvent)}' ({evt.Id}) into the outbox because no active transaction context was provided by '{nameof(NullOutboxTransactionProvider)}'.");
    }

    [Fact]
    public async Task PublishAsync_WhenEventNull_ThrowsArgumentNullException()
    {
        var sut = new OutboxEventPublisher(_outbox, _transactionProvider);
        Func<Task> act = async () => await sut.PublishAsync<OrderPlacedEvent>(null!);
        await act.Should().ThrowExactlyAsync<ArgumentNullException>();
    }

    [Fact]
    public async Task PublishAsync_WhenNoTransactionContext_ThrowsInvalidOperationException()
    {
        _transactionProvider.CurrentTransaction.Returns((IOutboxTransactionContext?)null);
        var sut = new OutboxEventPublisher(_outbox, _transactionProvider);
        var evt = new OrderPlacedEvent("ORD-123", 99.99m);

        Func<Task> act = async () => await sut.PublishAsync(evt);

        var thrown = await act.Should().ThrowExactlyAsync<InvalidOperationException>();
        thrown.WithMessage($"Cannot store event '{nameof(OrderPlacedEvent)}' ({evt.Id}) into the outbox because no active transaction context was provided by '{_transactionProvider.GetType().Name}'.");
    }

    [Fact]
    public async Task PublishAsync_WithCancelledToken_ThrowsOperationCanceledException()
    {
        var sut = new OutboxEventPublisher(_outbox, _transactionProvider);
        var evt = new OrderPlacedEvent("ORD-CANCELLED", 10.0m);
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        Func<Task> act = async () => await sut.PublishAsync(evt, cts.Token);

        await act.Should().ThrowExactlyAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task PublishAsync_WithCancelledToken_EvenIfTransactionContextNull_ThrowsOperationCanceledExceptionBeforeCheckingTransaction()
    {
        _transactionProvider.CurrentTransaction.Returns((IOutboxTransactionContext?)null);
        var sut = new OutboxEventPublisher(_outbox, _transactionProvider);
        var evt = new OrderPlacedEvent("ORD-CANCELLED-NOTX", 10.0m);
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        Func<Task> act = async () => await sut.PublishAsync(evt, cts.Token);

        await act.Should().ThrowExactlyAsync<OperationCanceledException>();
        _outbox.ReceivedCalls().Should().BeEmpty();
    }

    [Fact]
    public async Task PublishAsync_WhenTransactionContextActive_PassesNullMessageTypeAndEventIdHeader()
    {
        _transactionProvider.CurrentTransaction.Returns(_txContext);
        var sut = new OutboxEventPublisher(_outbox, _transactionProvider);
        var evt = new OrderPlacedEvent("ORD-123", 99.99m);
        using var cts = new CancellationTokenSource();

        await sut.PublishAsync(evt, cts.Token);

        await _outbox.Received(1).StoreAsync(
            evt,
            _txContext,
            Arg.Is<OutboxMessageMetadata>(m => m.MessageType == null && m.GetValue("x-event-id") == evt.Id.ToString()),
            null,
            cts.Token);
    }

    [Fact]
    public async Task PublishAsync_WithDefaultOutbox_ResolvesStableOutboxMessageAlias_AndHonorsThrowOnUnregisteredType()
    {
        var repository = new FakeOutboxRepository();
        var resolver = new InMemoryMessageTypeResolver([("orders.placed.v1", typeof(OrderPlacedEvent))]);
        var serializer = new DefaultOutboxJsonSerializer();
        var options = Options.Create(new OutboxRuntimeOptions { ThrowOnUnregisteredType = true });
        var defaultOutbox = new DefaultOutbox(repository, serializer, resolver, options, new OutboxMetrics());

        _transactionProvider.CurrentTransaction.Returns(_txContext);
        var sut = new OutboxEventPublisher(defaultOutbox, _transactionProvider);
        var registeredEvt = new OrderPlacedEvent("ORD-ALIAS", 125.00m);

        await sut.PublishAsync(registeredEvt);

        repository.Inner.GetPending().Should().ContainSingle();
        repository.Inner.GetPending()[0].MessageType.Should().Be("orders.placed.v1");

        var unregisteredEvt = new UnregisteredOrderEvent("ORD-UNREG");
        Func<Task> unregAct = async () => await sut.PublishAsync(unregisteredEvt);
        await unregAct.Should().ThrowAsync<OutboxTypeNotRegisteredException>();
    }

    private sealed record EnvelopeTestEvent(
        EventId Id,
        EventType Type,
        EventVersion Version,
        DateTimeOffset OccurredAt,
        EventMetadata Metadata) : IEvent, IEventEnvelope
    {
        public object GetPayload() => this;
    }

    [Fact]
    public async Task PublishAsync_EnvelopeEventWithOptionalFieldsAndContentType_MapsCorrectlyAndSkipsReservedHeaders()
    {
        _transactionProvider.CurrentTransaction.Returns(_txContext);
        var sut = new OutboxEventPublisher(_outbox, _transactionProvider);

        var metadata = new EventMetadata(
            correlationId: CorrelationId.Empty,
            causationId: CausationId.Empty,
            tenantId: TenantId.Empty,
            source: null,
            contentType: "application/vnd.custom+json",
            customHeaders: new Dictionary<string, string>
            {
                ["x-event-id"] = "spoofed-id",
                ["x-custom"] = "val-1"
            });

        var evt = new EnvelopeTestEvent(
            EventId.New(),
            EventType.From("orders.env.v1"),
            EventVersion.V1,
            DateTimeOffset.UtcNow,
            metadata);

        await sut.PublishAsync(evt);

        await _outbox.Received(1).StoreAsync(
            evt,
            _txContext,
            Arg.Is<OutboxMessageMetadata>(m =>
                m.CorrelationId == null &&
                m.CausationId == null &&
                m.TenantId == null &&
                m.GetValue("content-type") == "application/vnd.custom+json" &&
                m.GetValue("x-event-id") == evt.Id.ToString() &&
                m.GetValue("x-custom") == "val-1"),
            null,
            CancellationToken.None);
    }

    [Fact]
    public async Task PublishAsync_EnvelopeEventWithWhitespaceContentType_OmitsContentTypeHeader()
    {
        _transactionProvider.CurrentTransaction.Returns(_txContext);
        var sut = new OutboxEventPublisher(_outbox, _transactionProvider);

        var metadata = new EventMetadata(
            correlationId: CorrelationId.Empty,
            causationId: CausationId.Empty,
            tenantId: TenantId.Empty,
            source: "   ",
            contentType: "   ",
            customHeaders: new Dictionary<string, string>());

        var evt = new EnvelopeTestEvent(
            EventId.New(),
            EventType.From("orders.env.v1"),
            EventVersion.V1,
            DateTimeOffset.UtcNow,
            metadata);

        await sut.PublishAsync(evt);

        await _outbox.Received(1).StoreAsync(
            evt,
            _txContext,
            Arg.Is<OutboxMessageMetadata>(m =>
                m.GetValue("content-type") == null &&
                m.GetValue("ce-source") == null),
            null,
            CancellationToken.None);
    }
}
