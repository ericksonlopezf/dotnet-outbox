// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Testing;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace EricksonLopez.Outbox.Testing.Tests;

public sealed class OutboxTestingComprehensiveTests
{
    private sealed record TestOrderCreated(string OrderId);
    private sealed record TestOrderCancelled(string OrderId);

    private static OutboxMessage CreateMsg(
        Guid? id = null,
        DateTimeOffset? createdAt = null,
        DateTimeOffset? deliverAt = null,
        DateTimeOffset? processedAt = null,
        int retryCount = 0,
        string? correlationId = null,
        string? causationId = null) =>
        new(
            id ?? Guid.NewGuid(),
            "order.created.v1",
            new byte[] { 1, 2 },
            correlationId,
            causationId,
            ReadOnlyMemory<byte>.Empty,
            createdAt ?? DateTimeOffset.UtcNow,
            processedAt,
            deliverAt,
            OutboxMessageStatus.Pending,
            retryCount,
            null);

    [Fact]
    public async Task FakeBrokerPublisher_And_FakeBrokerAssertion_CoverAllPaths()
    {
        var broker = new FakeBrokerPublisher();
        var ctx = new DispatchContext(CancellationToken.None, 1);

        // Typed publish with explicit MessageType and fallback typeof(T).Name
        var envTyped = new MessageEnvelope<TestOrderCreated>(new TestOrderCreated("1"), new OutboxMessageMetadata("Corr-1", null, "order.created.v1"));
        var envFallback = new MessageEnvelope<TestOrderCreated>(new TestOrderCreated("2"), new OutboxMessageMetadata("Corr-2", null, null));
        (await broker.PublishAsync(envTyped, ctx)).Success.Should().BeTrue();
        (await broker.PublishAsync(envFallback, ctx)).Success.Should().BeTrue();

        var batchRes = await broker.PublishBatchAsync(new[] { envTyped }, ctx);
        batchRes.Should().ContainSingle(r => r.Success);

        var rawMsg = CreateMsg(correlationId: "Corr-3") with { MessageType = "order.raw" };
        (await broker.PublishRawAsync(rawMsg, new OutboxMessageMetadata("Corr-3", null, "order.raw"), ctx)).Success.Should().BeTrue();
        broker.CapturedMessages.Should().HaveCount(4);

        // Assertions (pass + fail + case-insensitive type vs ordinal CorrelationId)
        broker.ShouldHavePublished("ORDER.CREATED.V1").Times(2);
        broker.ShouldHavePublished("order.created.v1").WithCorrelationId("Corr-1").AtLeastOnce();
        broker.ShouldHavePublished(nameof(TestOrderCreated)).Once();
        broker.ShouldHavePublished("order.raw").WithCorrelationId("Corr-3").Once();
        broker.ShouldHavePublished("order.raw").WithCorrelationId("corr-3").Never();
        broker.ShouldHavePublished("never.published").Never();

        Action badTimes = () => broker.ShouldHavePublished("order.created.v1").Times(1);
        badTimes.Should().Throw<InvalidOperationException>().WithMessage("*order.created.v1*1*2*");
        Action badAtLeastOnce = () => broker.ShouldHavePublished("missing").AtLeastOnce();
        badAtLeastOnce.Should().Throw<InvalidOperationException>().WithMessage("*missing*at least once*");
        Action badNever = () => broker.ShouldHavePublished("order.raw").Never();
        badNever.Should().Throw<InvalidOperationException>().WithMessage("*order.raw*never*1*");

        // Failure & recovery
        var customEx = new TimeoutException("boom");
        broker.WithFailure().Should().BeSameAs(broker);
        var defaultFail = await broker.PublishAsync(envTyped, ctx);
        defaultFail.Success.Should().BeFalse();
        defaultFail.Error.Should().BeOfType<InvalidOperationException>().Which.Message.Should().Contain("Simulated broker failure");

        broker.WithFailure(customEx);
        var rawFail = await broker.PublishRawAsync(rawMsg, default, ctx);
        rawFail.Success.Should().BeFalse();
        rawFail.Error.Should().BeSameAs(customEx);

        broker.WithSuccess().Should().BeSameAs(broker);
        (await broker.PublishRawAsync(rawMsg, default, ctx)).Success.Should().BeTrue();

        broker.Reset();
        broker.CapturedMessages.Should().BeEmpty();
    }

    [Fact]
    public async Task FakeOutboxDispatcher_CoversDirectRepoCancellationFailuresAndAssertions()
    {
        Action nullBroker = () => _ = new FakeOutboxDispatcher(null!);
        nullBroker.Should().Throw<ArgumentNullException>().WithParameterName("broker");

        var broker = new FakeBrokerPublisher();
        var repo = new InMemoryOutboxStoreRepository();
        var dispatcherNoRepo = new FakeOutboxDispatcher(broker);

        // Empty / null dispatch
        (await dispatcherNoRepo.DispatchAsync(null)).Should().Be(0);
        (await dispatcherNoRepo.DispatchAsync(Array.Empty<OutboxMessage>())).Should().Be(0);
        dispatcherNoRepo.ShouldHaveDispatchedNothing();
        Action failCount = () => dispatcherNoRepo.ShouldHaveDispatched(1);
        failCount.Should().Throw<InvalidOperationException>().WithMessage("*1*0*");

        // Explicit messages, including broker failure skipping one message
        var m1 = CreateMsg(correlationId: "c1", causationId: "ca1");
        var m2 = CreateMsg();
        (await dispatcherNoRepo.DispatchAsync(new[] { m1 })).Should().Be(1);
        dispatcherNoRepo.DispatchedMessages.Should().ContainSingle(x => x.Id == m1.Id);
        dispatcherNoRepo.ShouldHaveDispatched(1);
        Action failNothing = () => dispatcherNoRepo.ShouldHaveDispatchedNothing();
        failNothing.Should().Throw<InvalidOperationException>().WithMessage("*no messages*1*");

        broker.WithFailure();
        (await dispatcherNoRepo.DispatchAsync(new[] { m2 })).Should().Be(0);
        broker.WithSuccess();
        dispatcherNoRepo.Reset();
        dispatcherNoRepo.ShouldHaveDispatchedNothing();

        // Repository-backed dispatch marks messages as dispatched and respects cancellation
        await repo.InsertAsync(m1, new DummyTxContext());
        await repo.InsertAsync(m2, new DummyTxContext());
        var dispatcherWithRepo = new FakeOutboxDispatcher(broker, repo);
        (await dispatcherWithRepo.DispatchAsync()).Should().Be(2);
        repo.GetDispatched().Should().HaveCount(2);

        using var cts = new CancellationTokenSource();
        cts.Cancel();
        (await dispatcherWithRepo.DispatchAsync(new[] { m1 }, cts.Token)).Should().Be(0);
    }

    [Fact]
    public async Task FakeDeadLetterRepository_CoversAllOperationsAndBoundaries()
    {
        var dlq = new FakeDeadLetterRepository();
        dlq.IsFirstPartyImplementation.Should().BeTrue();
        dlq.Count.Should().Be(0);

        var t0 = new DateTimeOffset(2026, 12, 1, 12, 0, 0, TimeSpan.Zero);
        var d1 = new DeadLetterMessage(Guid.NewGuid(), Guid.NewGuid(), "t", ReadOnlyMemory<byte>.Empty, null, null, ReadOnlyMemory<byte>.Empty, t0, t0.AddMinutes(-5), 1, "r1", null);
        var d2 = new DeadLetterMessage(Guid.NewGuid(), Guid.NewGuid(), "t", ReadOnlyMemory<byte>.Empty, null, null, ReadOnlyMemory<byte>.Empty, t0, t0, 1, "r2", null);
        var d3 = new DeadLetterMessage(Guid.NewGuid(), Guid.NewGuid(), "t", ReadOnlyMemory<byte>.Empty, null, null, ReadOnlyMemory<byte>.Empty, t0, t0.AddMinutes(5), 1, "r3", null);

        await dlq.InsertAsync(d3);
        await dlq.InsertAsync(d1);
        await dlq.InsertAsync(d2);
        dlq.Count.Should().Be(3);
        dlq.Messages.Should().HaveCount(3);

        // Ordering & after boundary (strict >) & limit
        (await dlq.GetAsync(limit: 2)).Select(x => x.Id).Should().Equal(d1.Id, d2.Id);
        (await dlq.GetAsync(limit: 10, after: t0)).Select(x => x.Id).Should().Equal(d3.Id);

        // Purge boundary (< olderThan keeps t0)
        await dlq.PurgeAsync(t0);
        (await dlq.GetAsync()).Select(x => x.Id).Should().Equal(d2.Id, d3.Id);

        await dlq.DeleteAsync(d2.Id);
        dlq.Count.Should().Be(1);
        dlq.Messages.Should().ContainSingle(x => x.Id == d3.Id);

        dlq.Clear();
        dlq.Count.Should().Be(0);
    }

    [Fact]
    public async Task InMemoryOutboxStore_Tester_Assertions_And_Extensions_CoverPassAndFailPaths()
    {
        Action nullStore = () => _ = new OutboxTesterImpl(null!);
        nullStore.Should().Throw<ArgumentNullException>().WithParameterName("store");

        var store = new InMemoryOutboxStore();
        var tester = new OutboxTesterImpl(store);
        var tx = new DummyTxContext();

        await store.StoreAsync(new TestOrderCreated("o1"), tx);
        await store.StoreAsync<TestOrderCreated>(new[] { new TestOrderCreated("o2") }, tx);
        await store.StoreAsync(new TestOrderCreated("o3"), tx, new OutboxMessageMetadata("c", null, "t"), DateTimeOffset.UtcNow);
        await store.Publish(new TestOrderCreated("o4")).WithTransaction(tx).StoreAsync();

        store.TotalPublishedCount().Should().Be(4);
        store.GetPublishedMessages<TestOrderCreated>().Should().HaveCount(4);

        // Passing extension & tester assertions
        store.ShouldHavePublished<TestOrderCreated>().Should().HaveCount(4);
        store.ShouldHavePublished<TestOrderCreated>(x => x.OrderId == "o2").Should().ContainSingle();
        store.ShouldHavePublishedOnce<TestOrderCreated>(x => x.OrderId == "o3").OrderId.Should().Be("o3");
        store.ShouldHavePublishedTimes<TestOrderCreated>(4).Should().HaveCount(4);
        store.ShouldNotHavePublished<TestOrderCancelled>();
        store.ShouldNotHavePublished<TestOrderCreated>(x => x.OrderId == "missing");

        tester.ShouldHavePublished<TestOrderCreated>().WithCondition(x => x.OrderId == "o1").Once();
        tester.ShouldHavePublished<TestOrderCreated>().Times(4);
        tester.ShouldHavePublished<TestOrderCreated>().AtLeastOnce();
        tester.ShouldNotHavePublished<TestOrderCancelled>();
        tester.ShouldHavePublishedOnce<TestOrderCreated>(x => x.OrderId == "o4");
        tester.ShouldHavePublished<TestOrderCreated>(x => x.OrderId == "o1");
        tester.ShouldHavePublishedTimes<TestOrderCreated>(4);

        // Single item scenario for Once overloads
        store.Reset();
        store.TotalPublishedCount().Should().Be(0);
        await store.StoreAsync(new TestOrderCreated("only"), tx);
        store.ShouldHavePublishedOnce<TestOrderCreated>().OrderId.Should().Be("only");
        tester.ShouldHavePublishedOnce<TestOrderCreated>();

        // Failing paths verifying InvalidOperationException + messages
        Action failEmpty = () => store.ShouldHavePublished<TestOrderCancelled>();
        failEmpty.Should().Throw<InvalidOperationException>().WithMessage("*TestOrderCancelled*none were found*");

        Action failPred = () => store.ShouldHavePublished<TestOrderCreated>(x => x.OrderId == "nope");
        failPred.Should().Throw<InvalidOperationException>().WithMessage("*TestOrderCreated*1 messages*");

        await store.StoreAsync(new TestOrderCreated("extra"), tx);
        Action failOnceMany = () => store.ShouldHavePublishedOnce<TestOrderCreated>();
        failOnceMany.Should().Throw<InvalidOperationException>().WithMessage("*exactly one*TestOrderCreated*found 2*");

        Action failOncePred = () => store.ShouldHavePublishedOnce<TestOrderCreated>(x => x.OrderId == "nope");
        failOncePred.Should().Throw<InvalidOperationException>().WithMessage("*matching the predicate*found 0*2 messages*");

        Action failTimesStore = () => store.ShouldHavePublishedTimes<TestOrderCreated>(99);
        failTimesStore.Should().Throw<InvalidOperationException>().WithMessage("*99*TestOrderCreated*found 2*");

        Action failNotPub = () => store.ShouldNotHavePublished<TestOrderCreated>();
        failNotPub.Should().Throw<InvalidOperationException>().WithMessage("*TestOrderCreated*never be published*2 were found*");

        Action failNotPubPred = () => store.ShouldNotHavePublished<TestOrderCreated>(x => x.OrderId == "only");
        failNotPubPred.Should().Throw<InvalidOperationException>().WithMessage("*no messages*TestOrderCreated*found 1*");

        Action failAssertionOnce = () => tester.ShouldHavePublished<TestOrderCreated>().Once();
        failAssertionOnce.Should().Throw<InvalidOperationException>().WithMessage("*1 message(s)*TestOrderCreated*found 2*");

        Action failAssertionTimes = () => tester.ShouldHavePublished<TestOrderCreated>().Times(5);
        failAssertionTimes.Should().Throw<InvalidOperationException>().WithMessage("*5 message(s)*TestOrderCreated*found 2*");

        Action failAssertionAtLeast = () => tester.ShouldHavePublished<TestOrderCancelled>().AtLeastOnce();
        failAssertionAtLeast.Should().Throw<InvalidOperationException>().WithMessage("*at least one*TestOrderCancelled*none were found*");

        Action failAssertionNever = () => tester.ShouldHavePublished<TestOrderCreated>().Never();
        failAssertionNever.Should().Throw<InvalidOperationException>().WithMessage("*TestOrderCreated*never be published*2 were found*");
    }

    [Fact]
    public async Task InMemoryOutboxStoreRepository_CoversAllTransitionsFencingBackoffPurgeAndCollections()
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2026, 12, 10, 12, 0, 0, TimeSpan.Zero));
        var repo = new InMemoryOutboxStoreRepository(clock);
        var tx = new DummyTxContext();

        await Assert.ThrowsAsync<ArgumentNullException>(() => repo.InsertAsync(null!, tx).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => repo.MarkAsDispatchedAsync(null!).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => repo.MarkAsFailedAsync(null!, "e").AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => repo.RenewLeaseAsync(null!, TimeSpan.FromMinutes(1)).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => repo.ReleaseInFlightAsync(null!).AsTask());

        var now = clock.GetUtcNow();
        var idLow = new Guid("00000000-0000-0000-0000-000000000001");
        var idHigh = new Guid("ffffffff-ffff-ffff-ffff-ffffffffffff");
        var idFuture = Guid.NewGuid();
        var idDirectDisp = Guid.NewGuid();
        var idDirectFail = Guid.NewGuid();

        await repo.InsertBatchAsync(new[]
        {
            CreateMsg(id: idHigh, createdAt: now.AddMinutes(-1), deliverAt: now),
            CreateMsg(id: idLow, createdAt: now.AddMinutes(-1), deliverAt: null),
            CreateMsg(id: idFuture, createdAt: now, deliverAt: now.AddMinutes(10)),
            CreateMsg(id: idDirectDisp, createdAt: now),
            CreateMsg(id: idDirectFail, createdAt: now)
        }, tx);

        repo.GetPending().Should().HaveCount(5);
        (await repo.GetPendingCountAsync()).Should().Be(5);
        (await repo.GetMessageAsync(Guid.NewGuid())).Should().BeNull();
        (await repo.GetMessageAsync(idLow, now)).Should().NotBeNull();

        // Pending direct dispatch / fail (FencingToken == 0)
        var directDisp = (await repo.GetMessageAsync(idDirectDisp))!;
        var directFail = (await repo.GetMessageAsync(idDirectFail))!;
        await repo.MarkAsDispatchedAsync(new[] { directDisp });
        await repo.MarkAsFailedAsync(new[] { directFail }, "pending-fail", isDeadLetter: false);
        (await repo.GetMessageAsync(idDirectDisp))!.Status.Should().Be(OutboxMessageStatus.Pending); // preserved copy stored in _dispatched
        repo.GetDispatched().Should().ContainSingle(m => m.Id == idDirectDisp);
        var failedDirectMsg = (await repo.GetMessageAsync(idDirectFail))!;
        failedDirectMsg.RetryCount.Should().Be(1);
        failedDirectMsg.Status.Should().Be(OutboxMessageStatus.Failed);
        repo.GetPending().Should().Contain(m => m.Id == idDirectFail);
        repo.GetFailed().Should().NotContain(m => m.Id == idDirectFail);

        // FetchPending ordering by CreatedAt then Id + DeliverAt <= now + BatchSize
        var claimed = await repo.FetchPendingAsync(2);
        claimed.Select(m => m.Id).Should().Equal(idLow, idHigh);
        repo.GetInFlight().Should().HaveCount(2);
        (await repo.GetMessageAsync(idLow))!.Status.Should().Be(OutboxMessageStatus.InFlight);

        // Stale fencing rejection (>0) vs wildcard FencingToken == 0 on in-flight messages
        var stale = claimed[0] with { FencingToken = claimed[0].FencingToken + 999 };
        await repo.MarkAsDispatchedAsync(new[] { stale });
        await repo.MarkAsFailedAsync(new[] { stale }, "stale", isDeadLetter: true);
        (await repo.RenewLeaseAsync(new[] { stale }, TimeSpan.FromMinutes(1))).Should().Be(0);
        await repo.ReleaseInFlightAsync(new[] { stale }, now);
        (await repo.GetMessageAsync(idLow))!.Status.Should().Be(OutboxMessageStatus.InFlight);

        // RenewLease updates FetchedAt; boundary FetchedAt == threshold NOT reclaimed
        clock.Advance(TimeSpan.FromMinutes(4));
        (await repo.RenewLeaseAsync(new[] { claimed[0] with { FencingToken = 0 } }, TimeSpan.FromMinutes(5))).Should().Be(1);
        clock.Advance(TimeSpan.FromMinutes(5)); // claimed[0] FetchedAt is 5m ago (== threshold), claimed[1] is 9m ago (< threshold -> reclaimed!)
        (await repo.ReclaimStaleMessagesAsync(TimeSpan.FromMinutes(5))).Should().Be(1);
        (await repo.GetMessageAsync(idHigh))!.Status.Should().Be(OutboxMessageStatus.Pending);

        // ReleaseInFlight: wildcard fence=0 works, explicit deliverAt sets new DeliverAt, null deliverAt preserves existing DeliverAt
        var relAt = clock.GetUtcNow().AddMinutes(20);
        await repo.ReleaseInFlightAsync(new[] { claimed[0] with { FencingToken = 0 } }, deliverAt: relAt);
        (await repo.GetMessageAsync(idLow))!.DeliverAt.Should().Be(relAt);
        clock.Advance(TimeSpan.FromMinutes(25));
        var relClaim = (await repo.FetchPendingAsync(1)).Single(m => m.Id == idLow);
        await repo.ReleaseInFlightAsync(new[] { relClaim }, deliverAt: null);
        (await repo.GetMessageAsync(idLow))!.DeliverAt.Should().Be(relAt);

        // Poison reclamation after 10 retries moves to _failed
        var idPoison = Guid.NewGuid();
        await repo.InsertAsync(CreateMsg(id: idPoison, createdAt: clock.GetUtcNow(), retryCount: 9), tx);
        var poisonClaim = await repo.FetchPendingAsync(10);
        clock.Advance(TimeSpan.FromMinutes(10));
        (await repo.ReclaimStaleMessagesAsync(TimeSpan.FromMinutes(5))).Should().BeGreaterThanOrEqualTo(1);
        var deadPoison = await repo.GetMessageAsync(idPoison);
        deadPoison!.Status.Should().Be(OutboxMessageStatus.DeadLettered);
        deadPoison.Error.Should().Contain("Dead-lettered: Maximum retry limit exceeded");
        repo.GetFailed().Should().ContainSingle(m => m.Id == idPoison);

        // Wildcard FencingToken=0 MarkAsFailedAsync (isDeadLetter: true) moves from _inFlight to _failed, NOT _pending
        var dlId = Guid.NewGuid();
        await repo.InsertAsync(CreateMsg(id: dlId, createdAt: clock.GetUtcNow()), tx);
        var deadClaim = await repo.FetchPendingAsync(10);
        var deadTarget = deadClaim.Single(m => m.Id == dlId);
        await repo.MarkAsFailedAsync(new[] { deadTarget with { FencingToken = 0 } }, "fatal-err", isDeadLetter: true);
        repo.GetFailed().Should().Contain(m => m.Id == dlId && m.Status == OutboxMessageStatus.DeadLettered);
        repo.GetPending().Should().NotContain(m => m.Id == dlId);

        // Wildcard FencingToken=0 MarkAsDispatchedAsync works; PurgeDispatchedMessagesAsync uses ProcessedAt ?? CreatedAt + batchSize break
        var pDisp1 = CreateMsg(id: Guid.NewGuid(), createdAt: clock.GetUtcNow().AddHours(10), processedAt: clock.GetUtcNow().AddHours(-5));
        var pDisp2 = CreateMsg(id: Guid.NewGuid(), createdAt: clock.GetUtcNow().AddHours(-5), processedAt: null);
        var pDisp3 = CreateMsg(id: Guid.NewGuid(), createdAt: clock.GetUtcNow().AddHours(-5), processedAt: null);
        await repo.InsertBatchAsync(new[] { pDisp1, pDisp2, pDisp3 }, tx);
        var fetchedForDisp = await repo.FetchPendingAsync(10);
        await repo.MarkAsDispatchedAsync(fetchedForDisp.Select(m => m with { FencingToken = 0 }).ToArray());

        (await repo.PurgeDispatchedMessagesAsync(now.AddTicks(1), batchSize: 1)).Should().Be(1); // p1 kept or 1 of earlier purged
        var purged2 = await repo.PurgeDispatchedMessagesAsync(clock.GetUtcNow().AddHours(-1), batchSize: 2);
        purged2.Should().Be(2);
        repo.GetDispatched().Should().ContainSingle();

        // Populate _inFlight too right before Reset() so Reset() is verified to clear _pending, _inFlight, _dispatched, and _failed
        await repo.InsertAsync(CreateMsg(id: Guid.NewGuid(), createdAt: clock.GetUtcNow()), tx);
        await repo.InsertAsync(CreateMsg(id: Guid.NewGuid(), createdAt: clock.GetUtcNow()), tx);
        (await repo.FetchPendingAsync(1)).Should().ContainSingle();
        repo.GetPending().Should().NotBeEmpty();
        repo.GetInFlight().Should().NotBeEmpty();
        repo.GetDispatched().Should().NotBeEmpty();
        repo.GetFailed().Should().NotBeEmpty();

        // Reset clears all 4 dictionaries
        repo.Reset();
        repo.GetPending().Should().BeEmpty();
        repo.GetInFlight().Should().BeEmpty();
        repo.GetDispatched().Should().BeEmpty();
        repo.GetFailed().Should().BeEmpty();
    }

    private sealed class DummyTxContext : IOutboxTransactionContext
    {
        public object Connection { get; } = new();
        public object Transaction { get; } = new();
    }
}
