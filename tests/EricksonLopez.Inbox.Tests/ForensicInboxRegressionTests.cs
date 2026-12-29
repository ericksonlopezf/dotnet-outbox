// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Inbox.Core;
using EricksonLopez.Inbox.Storage;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace EricksonLopez.Inbox.Tests;

public sealed class ForensicInboxRegressionTests
{
    [Fact]
    public async Task FW027_DefaultInboxConsumerFilter_WhenHandlerThrows_ReleasesReservationSoRedeliveryExecutes()
    {
        var store = new InMemoryInboxStore();
        var filter = new DefaultInboxConsumerFilter(store, NullLogger<DefaultInboxConsumerFilter>.Instance);

        int handlerExecutions = 0;
        Func<Task> firstDelivery = async () => await filter.ExecuteIdempotentlyAsync(
            "msg-payment-001",
            "PaymentConsumer",
            _ =>
            {
                handlerExecutions++;
                throw new InvalidOperationException("transient downstream DB timeout before commit");
            });

        await firstDelivery.Should().ThrowAsync<InvalidOperationException>();
        handlerExecutions.Should().Be(1);

        // Broker redelivers the exact same message after transient failure: MUST NOT be silently dropped!
        var executedOnRetry = await filter.ExecuteIdempotentlyAsync(
            "msg-payment-001",
            "PaymentConsumer",
            _ =>
            {
                handlerExecutions++;
                return ValueTask.CompletedTask;
            });

        executedOnRetry.Should().BeTrue("redelivery after failed handler must execute and succeed");
        handlerExecutions.Should().Be(2, "failed handler execution must release inbox reservation so redelivery processes the message instead of losing it permanently");
    }

    [Fact]
    public async Task V50_TwoPhaseLease_ConcurrentRedeliveryThrowsInProgress_UntilFirstHandlerCompletesOrLeaseExpires()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 14, 12, 0, 0, TimeSpan.Zero));
        var store = new InMemoryInboxStore(fakeTime);
        var filter = new DefaultInboxConsumerFilter(store, NullLogger<DefaultInboxConsumerFilter>.Instance, fakeTime);

        var handlerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowHandlerToFinish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var worker1Task = filter.ExecuteIdempotentlyAsync(
            "msg-concurrent-1",
            "OrderConsumer",
            async _ =>
            {
                handlerEntered.TrySetResult();
                await allowHandlerToFinish.Task;
            }).AsTask();

        await handlerEntered.Task;

        // Concurrent delivery while Worker 1 is still executing MUST throw InboxMessageInProgressException (not return false!)
        Func<Task> concurrentWorker2 = async () => await filter.ExecuteIdempotentlyAsync(
            "msg-concurrent-1",
            "OrderConsumer",
            _ => ValueTask.CompletedTask);

        await concurrentWorker2.Should().ThrowAsync<InboxMessageInProgressException>();

        allowHandlerToFinish.TrySetResult();
        (await worker1Task).Should().BeTrue();

        // Once Worker 1 completed, subsequent delivery returns false (AlreadyCompleted)
        var afterComplete = await filter.ExecuteIdempotentlyAsync(
            "msg-concurrent-1",
            "OrderConsumer",
            _ => ValueTask.CompletedTask);
        afterComplete.Should().BeFalse();
    }
}
