// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Inbox;
using EricksonLopez.Inbox.Persistence;
using EricksonLopez.Inbox.Storage;
using EricksonLopez.Outbox.MassTransit;
using EricksonLopez.Outbox.Persistence;
using MassTransit;
using Microsoft.Extensions.Time.Testing;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Xunit;

#pragma warning disable CA2012

namespace EricksonLopez.Outbox.Tests.MassTransit;

public sealed class InboxIdempotencyFilterTests
{
    public sealed class TestMessage;

    public sealed class SecondTestMessage;

    [Fact]
    public async Task ConstructorAndSend_ValidateNullAndLeaseDurationGuards()
    {
        Action zeroLease = () => _ = new InboxIdempotencyFilter<TestMessage>(TimeSpan.Zero);
        zeroLease.Should().Throw<ArgumentOutOfRangeException>()
            .WithParameterName("leaseDuration")
            .WithMessage("*strictly greater*");

        Action negativeLease = () => _ = new InboxIdempotencyFilter<TestMessage>(TimeSpan.FromSeconds(-1));
        negativeLease.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("leaseDuration");

        var filter = new InboxIdempotencyFilter<TestMessage>();
        var next = Substitute.For<IPipe<ConsumeContext<TestMessage>>>();
        var ctx = Substitute.For<ConsumeContext<TestMessage>>();

        Func<Task> nullCtx = async () => await filter.Send(null!, next);
        await nullCtx.Should().ThrowAsync<ArgumentNullException>().WithParameterName("context");

        Func<Task> nullNext = async () => await filter.Send(ctx, null!);
        await nullNext.Should().ThrowAsync<ArgumentNullException>().WithParameterName("next");

        Action nullProbe = () => filter.Probe(null!);
        nullProbe.Should().Throw<ArgumentNullException>().WithParameterName("context");
    }

    [Fact]
    public async Task Send_Should_Bypass_If_No_MessageId()
    {
        var context = Substitute.For<ConsumeContext<TestMessage>>();
        context.MessageId.Returns((Guid?)null);
        var next = Substitute.For<IPipe<ConsumeContext<TestMessage>>>();

        var filter = new InboxIdempotencyFilter<TestMessage>();
        await filter.Send(context, next);

        await next.Received(1).Send(context);
    }

    [Fact]
    public async Task Send_Should_FailClosed_If_No_ServiceProvider_Or_Missing_InboxStore()
    {
        var filter = new InboxIdempotencyFilter<TestMessage>();
        var next = Substitute.For<IPipe<ConsumeContext<TestMessage>>>();

        var ctxNoPayload = Substitute.For<ConsumeContext<TestMessage>>();
        ctxNoPayload.MessageId.Returns(Guid.NewGuid());
        IServiceProvider? sp = null;
        ctxNoPayload.TryGetPayload(out sp).Returns(false);

        Func<Task> actNoPayload = async () => await filter.Send(ctxNoPayload, next);
        (await actNoPayload.Should().ThrowExactlyAsync<InvalidOperationException>())
            .WithMessage("*IServiceProvider*");

        var ctxNullSp = Substitute.For<ConsumeContext<TestMessage>>();
        ctxNullSp.MessageId.Returns(Guid.NewGuid());
        ctxNullSp.TryGetPayload(out Arg.Any<IServiceProvider?>()).Returns(x =>
        {
            x[0] = null;
            return true;
        });

        Func<Task> actNullSp = async () => await filter.Send(ctxNullSp, next);
        (await actNullSp.Should().ThrowExactlyAsync<InvalidOperationException>())
            .WithMessage("*IServiceProvider*");

        var ctxNoStore = Substitute.For<ConsumeContext<TestMessage>>();
        ctxNoStore.MessageId.Returns(Guid.NewGuid());
        var emptySp = Substitute.For<IServiceProvider>();
        ctxNoStore.TryGetPayload(out Arg.Any<IServiceProvider?>()).Returns(x =>
        {
            x[0] = emptySp;
            return true;
        });

        Func<Task> actNoStore = async () => await filter.Send(ctxNoStore, next);
        (await actNoStore.Should().ThrowExactlyAsync<InvalidOperationException>())
            .WithMessage("*IInboxStore*");

        await next.DidNotReceiveWithAnyArgs().Send(default!);
    }

    [Fact]
    public async Task Send_Claimed_ExecutesNextAndCompletesWithMessageTypeScopedConsumerId()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 14, 12, 0, 0, TimeSpan.Zero));
        var lease = TimeSpan.FromMinutes(3);
        var context = Substitute.For<ConsumeContext<TestMessage>>();
        var msgId = Guid.NewGuid();
        context.MessageId.Returns(msgId);
        var rc = Substitute.For<ReceiveContext>();
        rc.InputAddress.Returns(new Uri("queue:test"));
        context.ReceiveContext.Returns(rc);

        var expectedConsumerId = $"queue:test:{typeof(TestMessage).FullName}";
        var store = Substitute.For<IInboxStore>();
        store.TryClaimAsync(
            Arg.Is<IInboxEntry>(e =>
                e.MessageId == msgId.ToString() &&
                e.ConsumerName == expectedConsumerId &&
                e.ProcessedAt == fakeTime.GetUtcNow() &&
                e.LockedUntil == fakeTime.GetUtcNow() + lease),
            lease,
            null,
            Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(InboxClaimResult.Claimed));
        store.CompleteAsync(msgId.ToString(), expectedConsumerId, null, Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(true));

        var sp = Substitute.For<IServiceProvider>();
        sp.GetService(typeof(IInboxStore)).Returns(store);
        context.TryGetPayload(out Arg.Any<IServiceProvider?>()).Returns(x =>
        {
            x[0] = sp;
            return true;
        });

        var next = Substitute.For<IPipe<ConsumeContext<TestMessage>>>();
        var filter = new InboxIdempotencyFilter<TestMessage>(lease, fakeTime);
        await filter.Send(context, next);

        await next.Received(1).Send(context);
        _ = store.Received(1).TryClaimAsync(
            Arg.Is<IInboxEntry>(e =>
                e.MessageId == msgId.ToString() &&
                e.ConsumerName == expectedConsumerId &&
                e.ProcessedAt == fakeTime.GetUtcNow() &&
                e.LockedUntil == fakeTime.GetUtcNow() + lease),
            lease,
            null,
            Arg.Any<CancellationToken>());
        _ = store.Received(1).CompleteAsync(msgId.ToString(), expectedConsumerId, null, Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Send_TwoDistinctConsumerMessageTypesOnSameQueue_DoNotCollide()
    {
        var sharedMessageId = Guid.NewGuid();
        var rc = Substitute.For<ReceiveContext>();
        rc.InputAddress.Returns(new Uri("queue:shared-orders"));

        var store = new InMemoryInboxStore();
        var sp = Substitute.For<IServiceProvider>();
        sp.GetService(typeof(IInboxStore)).Returns(store);

        var ctx1 = Substitute.For<ConsumeContext<TestMessage>>();
        ctx1.MessageId.Returns(sharedMessageId);
        ctx1.ReceiveContext.Returns(rc);
        ctx1.TryGetPayload(out Arg.Any<IServiceProvider?>()).Returns(x => { x[0] = sp; return true; });

        var ctx2 = Substitute.For<ConsumeContext<SecondTestMessage>>();
        ctx2.MessageId.Returns(sharedMessageId);
        ctx2.ReceiveContext.Returns(rc);
        ctx2.TryGetPayload(out Arg.Any<IServiceProvider?>()).Returns(x => { x[0] = sp; return true; });

        var next1 = Substitute.For<IPipe<ConsumeContext<TestMessage>>>();
        var next2 = Substitute.For<IPipe<ConsumeContext<SecondTestMessage>>>();

        await new InboxIdempotencyFilter<TestMessage>().Send(ctx1, next1);
        await new InboxIdempotencyFilter<SecondTestMessage>().Send(ctx2, next2);

        await next1.Received(1).Send(ctx1);
        await next2.Received(1).Send(ctx2);
    }

    [Fact]
    public async Task Send_AlreadyCompleted_ShortCircuitsWithoutCallingNextOrComplete()
    {
        var context = Substitute.For<ConsumeContext<TestMessage>>();
        context.MessageId.Returns(Guid.NewGuid());

        var store = Substitute.For<IInboxStore>();
        store.TryClaimAsync(Arg.Any<IInboxEntry>(), Arg.Any<TimeSpan>(), Arg.Any<IInboxTransactionContext?>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(InboxClaimResult.AlreadyCompleted));

        var sp = Substitute.For<IServiceProvider>();
        sp.GetService(typeof(IInboxStore)).Returns(store);
        context.TryGetPayload(out Arg.Any<IServiceProvider?>()).Returns(x => { x[0] = sp; return true; });

        var next = Substitute.For<IPipe<ConsumeContext<TestMessage>>>();
        await new InboxIdempotencyFilter<TestMessage>().Send(context, next);

        await next.DidNotReceiveWithAnyArgs().Send(default!);
        _ = store.DidNotReceiveWithAnyArgs().CompleteAsync(default!, default!, default, default);
    }

    [Fact]
    public async Task Send_AlreadyInProgress_ThrowsInboxMessageInProgressException()
    {
        var context = Substitute.For<ConsumeContext<TestMessage>>();
        var msgId = Guid.NewGuid();
        context.MessageId.Returns(msgId);

        var store = Substitute.For<IInboxStore>();
        store.TryClaimAsync(Arg.Any<IInboxEntry>(), Arg.Any<TimeSpan>(), Arg.Any<IInboxTransactionContext?>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(InboxClaimResult.AlreadyInProgress));

        var sp = Substitute.For<IServiceProvider>();
        sp.GetService(typeof(IInboxStore)).Returns(store);
        context.TryGetPayload(out Arg.Any<IServiceProvider?>()).Returns(x => { x[0] = sp; return true; });

        var next = Substitute.For<IPipe<ConsumeContext<TestMessage>>>();
        Func<Task> act = async () => await new InboxIdempotencyFilter<TestMessage>().Send(context, next);

        var ex = (await act.Should().ThrowExactlyAsync<InboxMessageInProgressException>()).Which;
        ex.MessageId.Should().Be(msgId.ToString());
        ex.ConsumerName.Should().Be($"UnknownQueue:{typeof(TestMessage).FullName}");
        await next.DidNotReceiveWithAnyArgs().Send(default!);
    }

    [Fact]
    public async Task Send_WhenNonTransactionalConsumerThrows_ReleasesClaimSoRedeliveryExecutes()
    {
        var msgId = Guid.NewGuid();
        var rc = Substitute.For<ReceiveContext>();
        rc.InputAddress.Returns(new Uri("queue:payments"));

        var store = new InMemoryInboxStore();
        var sp = Substitute.For<IServiceProvider>();
        sp.GetService(typeof(IInboxStore)).Returns(store);

        var context = Substitute.For<ConsumeContext<TestMessage>>();
        context.MessageId.Returns(msgId);
        context.ReceiveContext.Returns(rc);
        context.TryGetPayload(out Arg.Any<IServiceProvider?>()).Returns(x => { x[0] = sp; return true; });

        var filter = new InboxIdempotencyFilter<TestMessage>();

        int invocations = 0;
        var failingPipe = Substitute.For<IPipe<ConsumeContext<TestMessage>>>();
        failingPipe.Send(context).Returns<Task>(_ =>
        {
            invocations++;
            throw new InvalidOperationException("Downstream failure");
        });

        Func<Task> firstAttempt = async () => await filter.Send(context, failingPipe);
        await firstAttempt.Should().ThrowExactlyAsync<InvalidOperationException>();
        invocations.Should().Be(1);

        var succeedingPipe = Substitute.For<IPipe<ConsumeContext<TestMessage>>>();
        succeedingPipe.Send(context).Returns(_ =>
        {
            invocations++;
            return Task.CompletedTask;
        });

        await filter.Send(context, succeedingPipe);
        invocations.Should().Be(2);

        // Subsequent true duplicate after success is suppressed
        await filter.Send(context, succeedingPipe);
        invocations.Should().Be(2);
    }

    [Fact]
    public async Task Send_WhenReleaseThrowsAfterConsumerFault_PropagatesOriginalConsumerException()
    {
        var context = Substitute.For<ConsumeContext<TestMessage>>();
        context.MessageId.Returns(Guid.NewGuid());

        var store = Substitute.For<IInboxStore>();
        store.TryClaimAsync(Arg.Any<IInboxEntry>(), Arg.Any<TimeSpan>(), null, Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(InboxClaimResult.Claimed));
        store.ReleaseAsync(Arg.Any<string>(), Arg.Any<string>(), null, CancellationToken.None)
            .Throws(new InvalidOperationException("Release failed"));

        var sp = Substitute.For<IServiceProvider>();
        sp.GetService(typeof(IInboxStore)).Returns(store);
        context.TryGetPayload(out Arg.Any<IServiceProvider?>()).Returns(x => { x[0] = sp; return true; });

        var failingPipe = Substitute.For<IPipe<ConsumeContext<TestMessage>>>();
        failingPipe.Send(context).Returns<Task>(_ => throw new TimeoutException("Original consumer fault"));

        Func<Task> act = async () => await new InboxIdempotencyFilter<TestMessage>().Send(context, failingPipe);
        await act.Should().ThrowExactlyAsync<TimeoutException>().WithMessage("Original consumer fault");
    }

    [Fact]
    public async Task Send_BridgesRelationalOutboxTransactionContextToDbInboxTransactionContext_AndSkipsReleaseOnCatch()
    {
        var context = Substitute.For<ConsumeContext<TestMessage>>();
        var msgId = Guid.NewGuid();
        context.MessageId.Returns(msgId);

        var dbConn = Substitute.For<DbConnection>();
        var dbTx = Substitute.For<DbTransaction>();
        dbTx.Connection.Returns(dbConn);

        var relOutboxTx = Substitute.For<IRelationalOutboxTransactionContext>();
        relOutboxTx.DbConnection.Returns(dbConn);
        relOutboxTx.DbTransaction.Returns(dbTx);

        var accessor = new AmbientOutboxTransactionContextAccessor();
        IInboxTransactionContext? capturedClaimTx = null;
        IInboxTransactionContext? capturedCompleteTx = null;

        var store = Substitute.For<IInboxStore>();
        store.TryClaimAsync(Arg.Any<IInboxEntry>(), Arg.Any<TimeSpan>(), Arg.Any<IInboxTransactionContext?>(), Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                capturedClaimTx = callInfo.ArgAt<IInboxTransactionContext?>(2);
                return ValueTask.FromResult(InboxClaimResult.Claimed);
            });
        store.CompleteAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<IInboxTransactionContext?>(), Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                capturedCompleteTx = callInfo.ArgAt<IInboxTransactionContext?>(2);
                return ValueTask.FromResult(true);
            });

        var sp = Substitute.For<IServiceProvider>();
        sp.GetService(typeof(IInboxStore)).Returns(store);
        sp.GetService(typeof(IOutboxTransactionContextAccessor)).Returns(accessor);
        context.TryGetPayload(out Arg.Any<IServiceProvider?>()).Returns(x => { x[0] = sp; return true; });

        var filter = new InboxIdempotencyFilter<TestMessage>();
        var next = Substitute.For<IPipe<ConsumeContext<TestMessage>>>();

        using (accessor.BeginScope(relOutboxTx))
        {
            await filter.Send(context, next);
        }

        var bridgedClaim = capturedClaimTx.Should().BeOfType<DbInboxTransactionContext>().Subject;
        bridgedClaim.Connection.Should().BeSameAs(dbConn);
        bridgedClaim.Transaction.Should().BeSameAs(dbTx);
        capturedCompleteTx.Should().BeOfType<DbInboxTransactionContext>();

        // When transactional consumer throws, ReleaseAsync must NOT be called (outer transaction rollback handles it)
        var failingPipe = Substitute.For<IPipe<ConsumeContext<TestMessage>>>();
        failingPipe.Send(context).Returns<Task>(_ => throw new InvalidOperationException("Tx fault"));

        using (accessor.BeginScope(relOutboxTx))
        {
            Func<Task> act = async () => await filter.Send(context, failingPipe);
            await act.Should().ThrowExactlyAsync<InvalidOperationException>();
        }

        _ = store.DidNotReceiveWithAnyArgs().ReleaseAsync(default!, default!, default, default);
    }

    [Fact]
    public async Task Send_UsesExplicitIInboxTransactionContext_WhenRegisteredDirectly()
    {
        var context = Substitute.For<ConsumeContext<TestMessage>>();
        context.MessageId.Returns(Guid.NewGuid());

        var explicitTx = Substitute.For<IInboxTransactionContext>();
        var store = Substitute.For<IInboxStore>();
        store.TryClaimAsync(Arg.Any<IInboxEntry>(), Arg.Any<TimeSpan>(), explicitTx, Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(InboxClaimResult.Claimed));

        var sp = Substitute.For<IServiceProvider>();
        sp.GetService(typeof(IInboxStore)).Returns(store);
        sp.GetService(typeof(IInboxTransactionContext)).Returns(explicitTx);
        context.TryGetPayload(out Arg.Any<IServiceProvider?>()).Returns(x => { x[0] = sp; return true; });

        var next = Substitute.For<IPipe<ConsumeContext<TestMessage>>>();
        await new InboxIdempotencyFilter<TestMessage>().Send(context, next);

        _ = store.Received(1).TryClaimAsync(Arg.Any<IInboxEntry>(), Arg.Any<TimeSpan>(), explicitTx, Arg.Any<CancellationToken>());
        _ = store.Received(1).CompleteAsync(Arg.Any<string>(), Arg.Any<string>(), explicitTx, Arg.Any<CancellationToken>());
    }

    [Fact]
    public void Probe_Should_Configure_Scope()
    {
        var context = Substitute.For<ProbeContext>();
        var scope = Substitute.For<ProbeContext>();
        context.CreateScope("filters").Returns(scope);

        var filter = new InboxIdempotencyFilter<TestMessage>();
        filter.Probe(context);

        context.Received(1).CreateScope("filters");
        scope.Received(1).Add("filterType", "ericksonlopez-outbox-idempotency");
    }

    [Fact]
    public async Task Send_TransactionBridgingPrecedenceAndFallbackBranches_ResolveCorrectly()
    {
        var context = Substitute.For<ConsumeContext<TestMessage>>();
        context.MessageId.Returns(Guid.NewGuid());
        var next = Substitute.For<IPipe<ConsumeContext<TestMessage>>>();

        // 1. Direct IOutboxTransactionContext wins over IOutboxTransactionContextAccessor.Current;
        //    also exercises IRelationalOutboxTransactionContext with DbConnection == null but DbTransaction.Connection != null
        var dbConn = Substitute.For<DbConnection>();
        var dbTx = Substitute.For<DbTransaction>();
        dbTx.Connection.Returns(dbConn);

        var directRel = Substitute.For<IRelationalOutboxTransactionContext>();
        directRel.DbConnection.Returns((DbConnection?)null);
        directRel.DbTransaction.Returns(dbTx);

        var ambientRel = Substitute.For<IRelationalOutboxTransactionContext>();
        var ambientConn = Substitute.For<DbConnection>();
        var ambientDbTx = Substitute.For<DbTransaction>();
        ambientDbTx.Connection.Returns(ambientConn);
        ambientRel.DbConnection.Returns(ambientConn);
        ambientRel.DbTransaction.Returns(ambientDbTx);

        var accessor = new AmbientOutboxTransactionContextAccessor();
        IInboxTransactionContext? captured1 = null;
        var store = Substitute.For<IInboxStore>();
        store.TryClaimAsync(Arg.Any<IInboxEntry>(), Arg.Any<TimeSpan>(), Arg.Any<IInboxTransactionContext?>(), Arg.Any<CancellationToken>())
            .Returns(ci => { captured1 = ci.ArgAt<IInboxTransactionContext?>(2); return ValueTask.FromResult(InboxClaimResult.Claimed); });

        var sp1 = Substitute.For<IServiceProvider>();
        sp1.GetService(typeof(IInboxStore)).Returns(store);
        sp1.GetService(typeof(IOutboxTransactionContext)).Returns(directRel);
        sp1.GetService(typeof(IOutboxTransactionContextAccessor)).Returns(accessor);
        context.TryGetPayload(out Arg.Any<IServiceProvider?>()).Returns(x => { x[0] = sp1; return true; });

        using (accessor.BeginScope(ambientRel))
        {
            await new InboxIdempotencyFilter<TestMessage>().Send(context, next);
        }

        var bridged1 = captured1.Should().BeOfType<DbInboxTransactionContext>().Subject;
        bridged1.Transaction.Should().BeSameAs(dbTx);
        bridged1.Connection.Should().BeSameAs(dbConn);

        // 2. Non-relational IOutboxTransactionContext with raw DbConnection + DbTransaction (even if DbTransaction.Connection is null)
        var dbTxNullConn = Substitute.For<DbTransaction>();
        dbTxNullConn.Connection.Returns((DbConnection?)null);
        var rawOutbox1 = Substitute.For<IOutboxTransactionContext>();
        rawOutbox1.Connection.Returns(dbConn);
        rawOutbox1.Transaction.Returns(dbTxNullConn);
        var sp2 = Substitute.For<IServiceProvider>();
        sp2.GetService(typeof(IInboxStore)).Returns(store);
        sp2.GetService(typeof(IOutboxTransactionContext)).Returns(rawOutbox1);
        context.TryGetPayload(out Arg.Any<IServiceProvider?>()).Returns(x => { x[0] = sp2; return true; });

        await new InboxIdempotencyFilter<TestMessage>().Send(context, next);
        captured1.Should().BeOfType<DbInboxTransactionContext>().Which.Connection.Should().BeSameAs(dbConn);

        // 3. Non-relational IOutboxTransactionContext with Connection == null and DbTransaction.Connection != null
        var rawOutbox2 = Substitute.For<IOutboxTransactionContext>();
        rawOutbox2.Connection.Returns((object?)null);
        rawOutbox2.Transaction.Returns(dbTx);
        var sp3 = Substitute.For<IServiceProvider>();
        sp3.GetService(typeof(IInboxStore)).Returns(store);
        sp3.GetService(typeof(IOutboxTransactionContext)).Returns(rawOutbox2);
        context.TryGetPayload(out Arg.Any<IServiceProvider?>()).Returns(x => { x[0] = sp3; return true; });

        await new InboxIdempotencyFilter<TestMessage>().Send(context, next);
        captured1.Should().BeOfType<DbInboxTransactionContext>().Which.Transaction.Should().BeSameAs(dbTx);
    }
}
