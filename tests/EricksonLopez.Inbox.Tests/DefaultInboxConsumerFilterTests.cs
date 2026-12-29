// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Inbox.Configuration;
using EricksonLopez.Inbox.Core;
using EricksonLopez.Inbox.Persistence;
using EricksonLopez.Inbox.Storage;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Xunit;

namespace EricksonLopez.Inbox.Tests;

public sealed class DefaultInboxConsumerFilterTests
{
    [Fact]
    public void Constructor_NullStore_ThrowsArgumentNullException()
    {
        Action act = () => _ = new DefaultInboxConsumerFilter(null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("inboxStore");
    }

    [Fact]
    public void Constructor_WithLoggerOptionsAndTimeProvider_InitializesCorrectly()
    {
        var store = new InMemoryInboxStore();
        var logger = Substitute.For<ILogger<DefaultInboxConsumerFilter>>();
        var fakeTime = new FakeTimeProvider();
        var options = Options.Create(new InboxOptions { ClaimLeaseDuration = TimeSpan.FromMinutes(2) });

        var filter1 = new DefaultInboxConsumerFilter(store, logger, fakeTime);
        filter1.Should().NotBeNull();

        var filter2 = new DefaultInboxConsumerFilter(store, options, logger, fakeTime);
        filter2.Should().NotBeNull();
    }

    [Fact]
    public async Task ExecuteIdempotentlyAsync_NullArguments_ThrowArgumentNullException()
    {
        var store = new InMemoryInboxStore();
        var filter = new DefaultInboxConsumerFilter(store);

        Func<Task> act1 = async () => await filter.ExecuteIdempotentlyAsync(null!, "consumer", _ => ValueTask.CompletedTask);
        await act1.Should().ThrowAsync<ArgumentNullException>().WithParameterName("messageId");

        Func<Task> act2 = async () => await filter.ExecuteIdempotentlyAsync("msg-1", null!, _ => ValueTask.CompletedTask);
        await act2.Should().ThrowAsync<ArgumentNullException>().WithParameterName("consumerName");

        Func<Task> act3 = async () => await filter.ExecuteIdempotentlyAsync("msg-1", "consumer", null!);
        await act3.Should().ThrowAsync<ArgumentNullException>().WithParameterName("handler");
    }

    [Fact]
    public async Task ExecuteIdempotentlyAsync_Claimed_RunsHandlerAndCompletesWithExactTimestampLeaseAndTransaction()
    {
        var store = Substitute.For<IInboxStore>();
        var tx = Substitute.For<IInboxTransactionContext>();
        var fakeTime = new FakeTimeProvider();
        var fixedTime = new DateTimeOffset(2026, 8, 23, 15, 30, 0, TimeSpan.Zero);
        fakeTime.SetUtcNow(fixedTime);
        var lease = TimeSpan.FromMinutes(3);
        var options = Options.Create(new InboxOptions { ClaimLeaseDuration = lease });

        store.TryClaimAsync(Arg.Any<IInboxEntry>(), lease, tx, Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(InboxClaimResult.Claimed));
        store.CompleteAsync("order-100", "invoice-gen", tx, Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(true));

        var filter = new DefaultInboxConsumerFilter(store, options, timeProvider: fakeTime);
        using var cts = new CancellationTokenSource();
        var handlerInvokedWithToken = false;

        var result = await filter.ExecuteIdempotentlyAsync(
            "order-100",
            "invoice-gen",
            ct =>
            {
                handlerInvokedWithToken = ct == cts.Token;
                return ValueTask.CompletedTask;
            },
            tx,
            cts.Token);

        result.Should().BeTrue();
        handlerInvokedWithToken.Should().BeTrue();

        _ = store.Received(1).TryClaimAsync(
            Arg.Is<IInboxEntry>(e =>
                e.MessageId == "order-100" &&
                e.ConsumerName == "invoice-gen" &&
                e.ProcessedAt == fixedTime &&
                e.Status == InboxEntryStatus.InProgress &&
                e.LockedUntil == fixedTime.Add(lease)),
            lease,
            tx,
            cts.Token);

        _ = store.Received(1).CompleteAsync("order-100", "invoice-gen", tx, cts.Token);
        _ = store.DidNotReceiveWithAnyArgs().ReleaseAsync(default!, default!, default, default);
    }

    [Fact]
    public async Task ExecuteIdempotentlyAsync_AlreadyCompleted_LogsInformationAndReturnsFalseWithoutHandlerInvocation()
    {
        var store = Substitute.For<IInboxStore>();
        store.TryClaimAsync(Arg.Any<IInboxEntry>(), Arg.Any<TimeSpan>(), Arg.Any<IInboxTransactionContext?>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(InboxClaimResult.AlreadyCompleted));

        var logger = Substitute.For<ILogger<DefaultInboxConsumerFilter>>();
        var filter = new DefaultInboxConsumerFilter(store, logger);
        var handlerCalled = false;

        var result = await filter.ExecuteIdempotentlyAsync(
            "order-100",
            "invoice-gen",
            _ =>
            {
                handlerCalled = true;
                return ValueTask.CompletedTask;
            });

        result.Should().BeFalse();
        handlerCalled.Should().BeFalse();
        _ = store.DidNotReceiveWithAnyArgs().CompleteAsync(default!, default!, default, default);

        logger.Received(1).Log(
            LogLevel.Information,
            Arg.Any<EventId>(),
            Arg.Is<object>(o => o.ToString()!.Contains("Duplicate message detected in inbox: MessageId='order-100', Consumer='invoice-gen'")),
            null,
            Arg.Any<Func<object, Exception?, string>>());
    }

    [Fact]
    public async Task ExecuteIdempotentlyAsync_AlreadyInProgress_LogsWarningAndThrowsInboxMessageInProgressException()
    {
        var store = Substitute.For<IInboxStore>();
        store.TryClaimAsync(Arg.Any<IInboxEntry>(), Arg.Any<TimeSpan>(), Arg.Any<IInboxTransactionContext?>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(InboxClaimResult.AlreadyInProgress));

        var logger = Substitute.For<ILogger<DefaultInboxConsumerFilter>>();
        var filter = new DefaultInboxConsumerFilter(store, logger);
        var handlerCalled = false;

        Func<Task> act = async () => await filter.ExecuteIdempotentlyAsync(
            "order-777",
            "payment-worker",
            _ =>
            {
                handlerCalled = true;
                return ValueTask.CompletedTask;
            });

        var ex = (await act.Should().ThrowAsync<InboxMessageInProgressException>()).Which;
        ex.MessageId.Should().Be("order-777");
        ex.ConsumerName.Should().Be("payment-worker");
        handlerCalled.Should().BeFalse();
        _ = store.DidNotReceiveWithAnyArgs().CompleteAsync(default!, default!, default, default);

        logger.Received(1).Log(
            LogLevel.Warning,
            Arg.Any<EventId>(),
            Arg.Is<object>(o => o.ToString()!.Contains("Concurrent in-progress message detected in inbox: MessageId='order-777', Consumer='payment-worker'")),
            null,
            Arg.Any<Func<object, Exception?, string>>());
    }

    [Fact]
    public async Task ExecuteIdempotentlyAsync_WhenHandlerThrows_ReleasesClaimWithCancellationTokenNoneAndRethrows()
    {
        var store = Substitute.For<IInboxStore>();
        store.TryClaimAsync(Arg.Any<IInboxEntry>(), Arg.Any<TimeSpan>(), Arg.Any<IInboxTransactionContext?>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(InboxClaimResult.Claimed));

        var filter = new DefaultInboxConsumerFilter(store);
        using var cts = new CancellationTokenSource();

        Func<Task> act = async () => await filter.ExecuteIdempotentlyAsync(
            "order-500",
            "shipping-worker",
            _ => throw new InvalidOperationException("downstream failure"),
            cancellationToken: cts.Token);

        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("downstream failure");
        _ = store.Received(1).ReleaseAsync("order-500", "shipping-worker", null, CancellationToken.None);
        _ = store.DidNotReceiveWithAnyArgs().CompleteAsync(default!, default!, default, default);
    }

    [Fact]
    public async Task ExecuteIdempotentlyAsync_WhenHandlerAndReleaseBothThrow_LogsWarningAndRethrowsOriginalHandlerException()
    {
        var store = Substitute.For<IInboxStore>();
        var releaseEx = new InvalidOperationException("release db error");
        store.TryClaimAsync(Arg.Any<IInboxEntry>(), Arg.Any<TimeSpan>(), Arg.Any<IInboxTransactionContext?>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(InboxClaimResult.Claimed));
        store.ReleaseAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<IInboxTransactionContext?>(), Arg.Any<CancellationToken>())
            .Throws(releaseEx);

        var logger = Substitute.For<ILogger<DefaultInboxConsumerFilter>>();
        var filter = new DefaultInboxConsumerFilter(store, logger);

        Func<Task> act = async () => await filter.ExecuteIdempotentlyAsync(
            "order-501",
            "shipping-worker",
            _ => throw new TimeoutException("handler boom"));

        await act.Should().ThrowAsync<TimeoutException>().WithMessage("handler boom");

        logger.Received(1).Log(
            LogLevel.Warning,
            Arg.Any<EventId>(),
            Arg.Is<object>(o => o.ToString()!.Contains("Failed to release in-progress inbox claim after handler exception: MessageId='order-501', Consumer='shipping-worker'")),
            releaseEx,
            Arg.Any<Func<object, Exception?, string>>());
    }
}
