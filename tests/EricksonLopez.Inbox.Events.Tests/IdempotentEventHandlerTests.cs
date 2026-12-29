// Copyright © Erickson Lopez. MIT License.
using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Events.Envelopes;
using EricksonLopez.Events.Identifiers;
using EricksonLopez.Events.Metadata;
using EricksonLopez.Inbox.Core;
using EricksonLopez.Inbox.Persistence;
using EricksonLopez.Inbox.Storage;
using Microsoft.Extensions.Logging;
using NSubstitute;
using NSubstitute.Core;
using Xunit;
using EventId = EricksonLopez.Events.Identifiers.EventId;

namespace EricksonLopez.Inbox.Events.Tests;

[Trait("Category", "Unit")]
public sealed class IdempotentEventHandlerTests
{
    public sealed record SampleOrderPlaced(EventId Id, string OrderNumber, DateTimeOffset OccurredAt) : IIntegrationEvent;

    public sealed record SampleEnvelopeEvent(EventId Id, EventType Type, EventVersion Version, DateTimeOffset OccurredAt, EventMetadata Metadata) : IEvent, IEventEnvelope
    {
        public object GetPayload() => this;
    }

    public sealed class SplitIdEnvelopeEvent(EventId envelopeId, EventId baseId) : IEvent, IEventEnvelope
    {
        EventId IEventEnvelope.Id => envelopeId;
        EventId IEvent.Id => baseId;
        public EventType Type => default;
        public EventVersion Version => default;
        public DateTimeOffset OccurredAt => DateTimeOffset.UtcNow;
        public EventMetadata Metadata => EventMetadata.Empty;
        public object GetPayload() => this;
    }

    public sealed class SampleOrderPlacedHandler : IEventHandler<SampleOrderPlaced>
    {
        public bool Handled { get; private set; }

        public ValueTask HandleAsync(SampleOrderPlaced eventInstance, CancellationToken cancellationToken = default)
        {
            Handled = true;
            return ValueTask.CompletedTask;
        }
    }

    private readonly IEventHandler<SampleOrderPlaced> _innerHandler = Substitute.For<IEventHandler<SampleOrderPlaced>>();
    private readonly IInboxConsumerFilter _inboxFilter = Substitute.For<IInboxConsumerFilter>();
    private readonly ILogger<IdempotentEventHandler<SampleOrderPlaced>> _logger = Substitute.For<ILogger<IdempotentEventHandler<SampleOrderPlaced>>>();

    [Fact]
    public void Constructor_NullGuards_ThrowArgumentNullException()
    {
        Action act1 = () => _ = new IdempotentEventHandler<SampleOrderPlaced>(null!, _inboxFilter);
        act1.Should().Throw<ArgumentNullException>().WithParameterName("innerHandler");

        Action act2 = () => _ = new IdempotentEventHandler<SampleOrderPlaced>(_innerHandler, null!);
        act2.Should().Throw<ArgumentNullException>().WithParameterName("inboxFilter");
    }

    [Fact]
    public async Task Constructor_DefaultConsumerName_SetsFallbackToInnerHandlerTypeName()
    {
        string? capturedConsumerName = null;
        _inboxFilter.ExecuteIdempotentlyAsync(
            Arg.Any<string>(),
            Arg.Any<string>(),
            Arg.Any<Func<CancellationToken, ValueTask>>(),
            Arg.Any<IInboxTransactionContext?>(),
            Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                capturedConsumerName = callInfo.ArgAt<string>(1);
                return ValueTask.FromResult(true);
            });

        var realHandler = new SampleOrderPlacedHandler();
        var sut = new IdempotentEventHandler<SampleOrderPlaced>(realHandler, _inboxFilter);
        var evt = new SampleOrderPlaced(EventId.New(), "ORD-123", DateTimeOffset.UtcNow);

        await sut.HandleAsync(evt);

        capturedConsumerName.Should().Be(typeof(SampleOrderPlacedHandler).FullName);
    }

    [Fact]
    public async Task HandleAsync_NullEventOrEmptyEventId_ThrowsExpectedException()
    {
        var sut = new IdempotentEventHandler<SampleOrderPlaced>(_innerHandler, _inboxFilter, "OrderConsumer");

        Func<Task> actNull = async () => await sut.HandleAsync(null!);
        await actNull.Should().ThrowExactlyAsync<ArgumentNullException>().WithParameterName("eventInstance");

        var emptyEvt = new SampleOrderPlaced(EventId.Empty, "ORD-EMPTY", DateTimeOffset.UtcNow);
        Func<Task> actEmpty = async () => await sut.HandleAsync(emptyEvt);
        (await actEmpty.Should().ThrowAsync<InvalidOperationException>())
            .Which.Message.Should().Contain("Cannot deduplicate event of type").And.Contain("because its EventId is empty.");

        string? fallbackCapturedId = null;
        var splitFilter = Substitute.For<IInboxConsumerFilter>();
        splitFilter.ExecuteIdempotentlyAsync(
            Arg.Any<string>(),
            Arg.Any<string>(),
            Arg.Any<Func<CancellationToken, ValueTask>>(),
            Arg.Any<IInboxTransactionContext?>(),
            Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                fallbackCapturedId = ci.ArgAt<string>(0);
                return ValueTask.FromResult(true);
            });
        var splitSut = new IdempotentEventHandler<SplitIdEnvelopeEvent>(Substitute.For<IEventHandler<SplitIdEnvelopeEvent>>(), splitFilter, "SplitConsumer");
        var baseId = EventId.New();
        await splitSut.HandleAsync(new SplitIdEnvelopeEvent(EventId.Empty, baseId));
        fallbackCapturedId.Should().Be(baseId.ToString());
    }

    [Fact]
    public async Task HandleAsync_WhenEventImplementsIEventEnvelope_DerivesMessageIdFromEnvelopeId()
    {
        string? capturedMessageId = null;
        var envelopeHandler = Substitute.For<IEventHandler<SampleEnvelopeEvent>>();
        var envelopeFilter = Substitute.For<IInboxConsumerFilter>();

        envelopeFilter.ExecuteIdempotentlyAsync(
            Arg.Any<string>(),
            Arg.Any<string>(),
            Arg.Any<Func<CancellationToken, ValueTask>>(),
            Arg.Any<IInboxTransactionContext?>(),
            Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                capturedMessageId = callInfo.ArgAt<string>(0);
                return ValueTask.FromResult(true);
            });

        var sut = new IdempotentEventHandler<SampleEnvelopeEvent>(envelopeHandler, envelopeFilter, "EnvelopeConsumer");
        var eventId = EventId.New();
#pragma warning disable CS8625
        var envelopeEvt = new SampleEnvelopeEvent(eventId, default, default, DateTimeOffset.UtcNow, default);
#pragma warning restore CS8625

        await sut.HandleAsync(envelopeEvt);

        capturedMessageId.Should().Be(eventId.ToString());
    }

    [Fact]
    public async Task HandleAsync_WhenHandledIsTrue_ExecutesInnerHandler_AndDoesNotLogSkipped()
    {
        using var cts = new CancellationTokenSource();
        _logger.IsEnabled(Arg.Any<LogLevel>()).Returns(true);
        Func<CallInfo, ValueTask<bool>> callback = async callInfo =>
        {
            var handler = callInfo.ArgAt<Func<CancellationToken, ValueTask>>(2);
            var ct = callInfo.ArgAt<CancellationToken>(4);
            await handler(ct);
            return true;
        };

        _inboxFilter.ExecuteIdempotentlyAsync(
            Arg.Any<string>(),
            Arg.Any<string>(),
            Arg.Any<Func<CancellationToken, ValueTask>>(),
            Arg.Any<IInboxTransactionContext?>(),
            Arg.Any<CancellationToken>())
            .Returns(callback);

        var sut = new IdempotentEventHandler<SampleOrderPlaced>(_innerHandler, _inboxFilter, "OrderConsumer", _logger);
        var evt = new SampleOrderPlaced(EventId.New(), "ORD-999", DateTimeOffset.UtcNow);

        await sut.HandleAsync(evt, cts.Token);

        await _innerHandler.Received(1).HandleAsync(evt, cts.Token);
        _logger.DidNotReceive().Log(
            LogLevel.Debug,
            Arg.Any<Microsoft.Extensions.Logging.EventId>(),
            Arg.Any<object>(),
            Arg.Any<Exception?>(),
            Arg.Any<Func<object, Exception?, string>>());
    }

    [Fact]
    public async Task HandleAsync_WhenAlreadyCompleted_SkipsInnerHandlerAndLogsDebug()
    {
        _logger.IsEnabled(Arg.Any<LogLevel>()).Returns(true);
        _inboxFilter.ExecuteIdempotentlyAsync(
            Arg.Any<string>(),
            Arg.Any<string>(),
            Arg.Any<Func<CancellationToken, ValueTask>>(),
            Arg.Any<IInboxTransactionContext?>(),
            Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(false));

        var sut = new IdempotentEventHandler<SampleOrderPlaced>(_innerHandler, _inboxFilter, "OrderConsumer", _logger);
        var evt = new SampleOrderPlaced(EventId.New(), "ORD-999", DateTimeOffset.UtcNow);

        await sut.HandleAsync(evt);

        await _innerHandler.DidNotReceiveWithAnyArgs().HandleAsync(default!, default);
        var logCalls = _logger.ReceivedCalls().Where(c => c.GetMethodInfo().Name == "Log").ToList();
        logCalls.Should().ContainSingle();
        logCalls[0].GetArguments()[2]?.ToString().Should().Contain("was skipped as a duplicate by consumer 'OrderConsumer'");
    }

    [Fact]
    public async Task HandleAsync_ConcurrentDuplicateInProgress_PropagatesInboxMessageInProgressException()
    {
        var store = new InMemoryInboxStore();
        var realFilter = new DefaultInboxConsumerFilter(store);

        var handlerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finishFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var slowInner = Substitute.For<IEventHandler<SampleOrderPlaced>>();
        slowInner.HandleAsync(Arg.Any<SampleOrderPlaced>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                handlerEntered.TrySetResult();
                return new ValueTask(finishFirst.Task);
            });

        var sut = new IdempotentEventHandler<SampleOrderPlaced>(slowInner, realFilter, "OrderConsumer");
        var evt = new SampleOrderPlaced(EventId.New(), "ORD-CONCURRENT", DateTimeOffset.UtcNow);

        var firstDelivery = sut.HandleAsync(evt).AsTask();
        await handlerEntered.Task;

        // Concurrent duplicate MUST throw InboxMessageInProgressException
        Func<Task> concurrentDup = async () => await sut.HandleAsync(evt);
        await concurrentDup.Should().ThrowAsync<InboxMessageInProgressException>();

        finishFirst.TrySetResult();
        await firstDelivery;

        // Replay after completion is skipped silently
        await sut.HandleAsync(evt);
        await slowInner.Received(1).HandleAsync(evt, Arg.Any<CancellationToken>());
    }
}
