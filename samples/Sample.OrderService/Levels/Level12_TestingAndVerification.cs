// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Testing;
using Sample.OrderService.Domain.Aggregates.OrderAggregate;
using Sample.OrderService.Infrastructure.Testing;

namespace Sample.OrderService.Levels;

public sealed class Level12_TestingAndVerification : ILevel
{
    public int LevelNumber => 12;
    public string Title => "Testing & Zero-Mock In-Memory Verification";

    public async Task RunAsync()
    {
        // 1. Existing ShowcaseTestingGuide verification
        string guideResult = await ShowcaseTestingGuide.DemoBasicTestingFlowAsync(CancellationToken.None);
        if (!guideResult.StartsWith("Test Passed", StringComparison.Ordinal))
        {
            throw new InvalidOperationException(guideResult);
        }

        // 2. Full InMemoryOutboxStore + TestingOutboxExtensions + OutboxTesterImpl
        var store = new InMemoryOutboxStore();
        var tx = new OutboxTransactionContext(new object(), new object());
        var evt = new OrderCreatedEvent(Guid.NewGuid(), "CUST-TEST-12", 500m, DateTimeOffset.UtcNow);

        await store.StoreAsync(evt, tx, CancellationToken.None);
        await store.StoreAsync(new ReadOnlyMemory<OrderConfirmedEvent>([new OrderConfirmedEvent(Guid.NewGuid(), DateTimeOffset.UtcNow)]), tx);
        await store.Publish(new BatchTestEvent(10, "builder-test"))
            .WithTransaction(tx)
            .WithCorrelationId("corr-test-12")
            .StoreAsync();

        store.ShouldHavePublished<OrderCreatedEvent>();
        store.ShouldHavePublished<OrderCreatedEvent>(e => e.CustomerId == "CUST-TEST-12");
        store.ShouldHavePublishedOnce<OrderCreatedEvent>(e => e.Total == 500m);
        store.ShouldHavePublishedTimes<OrderConfirmedEvent>(1);
        store.ShouldNotHavePublished<OrderCreatedEvent>(e => e.Total < 0);
        if (store.TotalPublishedCount() != 3 || store.GetPublishedMessages<BatchTestEvent>().Count != 1)
        {
            throw new InvalidOperationException("InMemoryOutboxStore count assertion failed.");
        }

        IOutboxTester tester = new OutboxTesterImpl(store);
        tester.ShouldHavePublished<OrderCreatedEvent>(e => e.Total == 500m);
        tester.ShouldHavePublishedTimes<OrderConfirmedEvent>(1);
        tester.ShouldHavePublished<BatchTestEvent>().WithCondition(b => b.Index == 10).AtLeastOnce();
        tester.ShouldHavePublished<OrderCreatedEvent>().Times(1);

        // 3. FakeOutboxRepository, InMemoryOutboxStoreRepository, FakeDeadLetterRepository
        var fakeRepo = new FakeOutboxRepository(TimeProvider.System);
        var msg = new OutboxMessage(
            evt.Id, "order.created.v1", "{}"u8.ToArray(), "corr-test-12", null, "{}"u8.ToArray(),
            DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null);
        await fakeRepo.InsertAsync(msg, tx);
        await fakeRepo.InsertBatchAsync(ReadOnlyMemory<OutboxMessage>.Empty, tx);
        var fetched = await fakeRepo.FetchPendingAsync(10);
        _ = await fakeRepo.RenewLeaseAsync(fetched, TimeSpan.FromMinutes(1));
        await fakeRepo.ReleaseInFlightAsync(fetched);
        _ = await fakeRepo.GetPendingCountAsync();
        _ = await fakeRepo.GetMessageAsync(evt.Id);
        _ = await fakeRepo.GetMessageAsync(evt.Id, DateTimeOffset.UtcNow);
        _ = await fakeRepo.ReclaimStaleMessagesAsync(TimeSpan.FromMinutes(5));
        _ = await fakeRepo.PurgeDispatchedMessagesAsync(DateTimeOffset.UtcNow);

        var inner = fakeRepo.Inner;
        _ = inner.GetPending();
        _ = inner.GetInFlight();
        _ = inner.GetDispatched();
        _ = inner.GetFailed();
        inner.Reset();

        var fakeDlq = new FakeDeadLetterRepository();
        var dlqMsg = DeadLetterMessage.FromOutboxMessage(msg, 3, "TestReason");
        await fakeDlq.InsertAsync(dlqMsg);
        _ = await fakeDlq.GetAsync(10);
        await fakeDlq.DeleteAsync(dlqMsg.Id);
        await fakeDlq.PurgeAsync(DateTimeOffset.UtcNow);
        fakeDlq.Clear();

        // 4. FakeBrokerPublisher + IFakeBrokerAssertion + FakeOutboxDispatcher
        var broker = new FakeBrokerPublisher();
        broker.WithFailure(new TimeoutException("Simulated transient broker timeout"));
        var failRes = await broker.PublishRawAsync(msg, new OutboxMessageMetadata("corr-test-12", null, "order.created.v1"), new DispatchContext(CancellationToken.None, 1));
        if (!failRes.ShouldRetry)
        {
            throw new InvalidOperationException("Expected FakeBrokerPublisher.WithFailure to return retryable failure.");
        }

        broker.Reset();
        broker.WithSuccess();
        var dispatcher = new FakeOutboxDispatcher(broker, fakeRepo);
        int dispatched = await dispatcher.DispatchAsync([msg]);
        dispatcher.ShouldHaveDispatched(dispatched);
        broker.ShouldHavePublished("order.created.v1").WithCorrelationId("corr-test-12").Once();
        broker.ShouldHavePublished("order.created.v1").AtLeastOnce();
        broker.ShouldHavePublished("order.created.v1").Times(1);
        broker.ShouldHavePublished("order.missing.v1").Never();
        broker.Reset();
        dispatcher.Reset();
        dispatcher.ShouldHaveDispatchedNothing();
        store.Reset();

        Console.WriteLine("[Level 12] Verified InMemoryOutboxStore, OutboxTesterImpl, FakeBrokerPublisher, and FakeOutboxDispatcher.");
    }
}
