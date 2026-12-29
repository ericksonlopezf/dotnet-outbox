// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Outbox.EntityFrameworkCore.Tests;

public sealed class ForensicEfCoreRegressionTests
{
    [Fact]
    public async Task FailedMessages_AreIncrementedAndReSelectedAfterBackoff_AndDeleteOnDispatchTrueRemovesRow()
    {
        await using var keepAlive = new SqliteConnection($"Data Source=forensic_ef_{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await keepAlive.OpenAsync();

        var services = new ServiceCollection();
        services.AddDbContext<TestDbContext>(o => o.UseSqlite(keepAlive.ConnectionString));
        services.AddOutboxEntityFrameworkCore<TestDbContext>();
        await using var sp = services.BuildServiceProvider();

        using (var initScope = sp.CreateScope())
        {
            var db = initScope.ServiceProvider.GetRequiredService<TestDbContext>();
            await db.Database.EnsureCreatedAsync();
        }

        var msgId = Guid.NewGuid();
        using (var scope = sp.CreateScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<TestDbContext>();
            var repo = scope.ServiceProvider.GetRequiredService<IOutboxRepository>();
            await using var tx = await db.Database.BeginTransactionAsync();

            var msg = new OutboxMessage(
                msgId, "order.created.v1", Encoding.UTF8.GetBytes("{}"),
                "c1", null, Encoding.UTF8.GetBytes("{}"),
                DateTimeOffset.UtcNow.AddMinutes(-1), null, null, OutboxMessageStatus.Pending, 0, null);

            await repo.InsertAsync(msg, new OutboxTransactionContext<DbContext, Microsoft.EntityFrameworkCore.Storage.IDbContextTransaction>(db, tx));
            await db.SaveChangesAsync();
            await tx.CommitAsync();
        }

        using (var pollScope = sp.CreateScope())
        {
            var repo = pollScope.ServiceProvider.GetRequiredService<IOutboxRepository>();
            var claimed = await repo.FetchPendingAsync(10);
            claimed.Should().HaveCount(1);

            await repo.MarkAsFailedAsync(claimed, "broker down", isDeadLetter: false);
        }

        using (var checkScope = sp.CreateScope())
        {
            var db = checkScope.ServiceProvider.GetRequiredService<TestDbContext>();
            var entity = await db.Messages.FindAsync(msgId);
            entity.Should().NotBeNull();
            entity!.State.Should().Be((int)OutboxMessageStatus.Failed);
            entity.RetryCount.Should().Be(1, "MarkAsFailedAsync must increment RetryCount");
            entity.DeliverAt.Should().NotBeNull("MarkAsFailedAsync must schedule future exponential backoff DeliverAt");

            // Simulate backoff elapsed
            entity.DeliverAt = DateTimeOffset.UtcNow.AddSeconds(-1);
            await db.SaveChangesAsync();
        }

        using (var retryScope = sp.CreateScope())
        {
            var repo = retryScope.ServiceProvider.GetRequiredService<IOutboxRepository>();
            var reclaimedFailed = await repo.FetchPendingAsync(10);
            reclaimedFailed.Should().HaveCount(1, "FetchPendingAsync must re-select Failed (State=3) rows after backoff");

            await repo.MarkAsDispatchedAsync(reclaimedFailed);
        }

        using (var verifyScope = sp.CreateScope())
        {
            var db = verifyScope.ServiceProvider.GetRequiredService<TestDbContext>();
            var remaining = await db.Messages.FindAsync(msgId);
            remaining.Should().BeNull("default DeleteOnDispatch=true must remove dispatched row from EF Core table");
        }
    }

    [Fact]
    public async Task KleppmannFencingToken_And_RenewLeaseAsync_OnRealSqliteEfCore_RejectsStaleWorkerAndPreventsPrematureReclamation()
    {
        await using var keepAlive = new SqliteConnection($"Data Source=forensic_ef_fence_{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await keepAlive.OpenAsync();

        var now = new DateTimeOffset(2026, 9, 1, 15, 0, 0, TimeSpan.Zero);
        var clock = new Microsoft.Extensions.Time.Testing.FakeTimeProvider(now);

        var services = new ServiceCollection();
        services.AddDbContext<TestDbContext>(o => o.UseSqlite(keepAlive.ConnectionString));
        services.AddSingleton<TimeProvider>(clock);
        services.Configure<OutboxRuntimeOptions>(o =>
        {
            o.InstanceId = "ef-worker-shared";
            o.DeleteOnDispatch = false;
        });
        services.AddOutboxEntityFrameworkCore<TestDbContext>();
        await using var sp = services.BuildServiceProvider();

        using (var initScope = sp.CreateScope())
        {
            var db = initScope.ServiceProvider.GetRequiredService<TestDbContext>();
            await db.Database.EnsureCreatedAsync();
        }

        var msgId = Guid.NewGuid();
        using (var insertScope = sp.CreateScope())
        {
            var db = insertScope.ServiceProvider.GetRequiredService<TestDbContext>();
            var repo = insertScope.ServiceProvider.GetRequiredService<IOutboxRepository>();
            await using var tx = await db.Database.BeginTransactionAsync();

            var msg = new OutboxMessage(
                msgId, "order.fenced.v1", Encoding.UTF8.GetBytes("{}"),
                "c1", null, Encoding.UTF8.GetBytes("{}"),
                now.AddSeconds(-10), null, null, OutboxMessageStatus.Pending, 0, null);

            await repo.InsertAsync(msg, new OutboxTransactionContext<DbContext, Microsoft.EntityFrameworkCore.Storage.IDbContextTransaction>(db, tx));
            await db.SaveChangesAsync();
            await tx.CommitAsync();
        }

        IReadOnlyList<OutboxMessage> firstClaim;
        using (var scope1 = sp.CreateScope())
        {
            var repo = scope1.ServiceProvider.GetRequiredService<IOutboxRepository>();

            Func<Task> actBadLease = async () => await repo.RenewLeaseAsync(Array.Empty<OutboxMessage>(), TimeSpan.Zero);
            await actBadLease.Should().ThrowAsync<ArgumentOutOfRangeException>();
            (await repo.RenewLeaseAsync(Array.Empty<OutboxMessage>(), TimeSpan.FromMinutes(1))).Should().Be(0);

            firstClaim = await repo.FetchPendingAsync(10);
            firstClaim.Should().ContainSingle();
            firstClaim[0].FencingToken.Should().Be(1L);

            // Advance 4m (< 5m stale timeout) and renew lease
            clock.Advance(TimeSpan.FromMinutes(4));
            var renewed = await repo.RenewLeaseAsync(firstClaim, TimeSpan.FromMinutes(5));
            renewed.Should().Be(1);

            // Advance 3m (total 7m from claim, 3m from renewal) -> must NOT be reclaimed!
            clock.Advance(TimeSpan.FromMinutes(3));
            var prematureReclaim = await repo.ReclaimStaleMessagesAsync(TimeSpan.FromMinutes(5));
            prematureReclaim.Should().Be(0, "RenewLeaseAsync must update UpdatedAt and prevent premature stale reclamation");

            // Advance another 3m (6m since renewal > 5m stale timeout) -> now reclaimed!
            clock.Advance(TimeSpan.FromMinutes(3));
            var actualReclaim = await repo.ReclaimStaleMessagesAsync(TimeSpan.FromMinutes(5));
            actualReclaim.Should().Be(1);
        }

        IReadOnlyList<OutboxMessage> secondClaim;
        using (var scope2 = sp.CreateScope())
        {
            var repo = scope2.ServiceProvider.GetRequiredService<IOutboxRepository>();
            secondClaim = await repo.FetchPendingAsync(10);
            secondClaim.Should().ContainSingle();
            secondClaim[0].FencingToken.Should().Be(2L);

            // Zombie worker with stale FencingToken = 1 tries to renew, dispatch, fail, and release:
            (await repo.RenewLeaseAsync(firstClaim, TimeSpan.FromMinutes(5))).Should().Be(0);
            await repo.MarkAsDispatchedAsync(firstClaim);
            await repo.MarkAsFailedAsync(firstClaim, "stale error", isDeadLetter: false);
            await repo.ReleaseInFlightAsync(firstClaim, clock.GetUtcNow().AddMinutes(10));

            var check = await repo.GetMessageAsync(msgId, now);
            check.Should().NotBeNull();
            check!.Status.Should().Be(OutboxMessageStatus.InFlight, "stale fencing token 1 must be rejected across all state mutations");
            check.FencingToken.Should().Be(2L);

            // Active worker with FencingToken = 2 releases and then re-claims (token -> 3) and dispatches:
            await repo.ReleaseInFlightAsync(secondClaim);
            var released = await repo.GetMessageAsync(msgId);
            released!.Status.Should().Be(OutboxMessageStatus.Pending);

            var thirdClaim = await repo.FetchPendingAsync(10);
            thirdClaim.Should().ContainSingle();
            thirdClaim[0].FencingToken.Should().Be(3L);

            await repo.MarkAsDispatchedAsync(thirdClaim);
            var dispatched = await repo.GetMessageAsync(msgId);
            dispatched!.Status.Should().Be(OutboxMessageStatus.Dispatched);
            dispatched.FencingToken.Should().Be(3L);
        }
    }

    [Fact]
    public async Task DeadLetterRepository_SqliteAndInMemory_CoversTxInsertPaginationOrderingPurgeAndGuards()
    {
        await using var keepAlive = new SqliteConnection($"Data Source=forensic_ef_dlq_{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await keepAlive.OpenAsync();

        var services = new ServiceCollection();
        services.AddDbContext<TestDbContext>(o => o.UseSqlite(keepAlive.ConnectionString));
        services.AddOutboxEntityFrameworkCore<TestDbContext>();
        await using var sp = services.BuildServiceProvider();

        using (var initScope = sp.CreateScope())
        {
            await initScope.ServiceProvider.GetRequiredService<TestDbContext>().Database.EnsureCreatedAsync();
        }

        var dlqServices = new ServiceCollection();
        var dlqInterceptor = new TestSaveChangesInterceptor();
        dlqServices.AddSingleton(dlqInterceptor);
        dlqServices.AddDbContext<TestDbContext>((s, o) => o.UseSqlite(keepAlive.ConnectionString).AddInterceptors(s.GetRequiredService<TestSaveChangesInterceptor>()));
        dlqServices.AddOutboxEntityFrameworkCore<TestDbContext>();
        await using var dlqSp = dlqServices.BuildServiceProvider();
        var dlq = dlqSp.GetRequiredService<IDeadLetterRepository>();
        dlq.IsFirstPartyImplementation.Should().BeTrue();
        (await dlq.GetAsync(limit: 0)).Should().BeEmpty();
        (await dlq.GetAsync(limit: -1)).Should().BeEmpty();

        var t0 = new DateTimeOffset(2026, 10, 1, 12, 0, 0, TimeSpan.Zero);
        var idA = new Guid("00000000-0000-0000-0000-000000000001");
        var idB = new Guid("00000000-0000-0000-0000-000000000002");
        var idC = new Guid("00000000-0000-0000-0000-000000000003");

        // Transactional insert via DbContext (new + duplicate no-op) + verify immediately BEFORE non-tx insert
        using (var scope = dlqSp.CreateScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<TestDbContext>();
            await using var tx = await db.Database.BeginTransactionAsync();
            var txCtx = new OutboxTransactionContext<DbContext, IDbContextTransaction>(db, tx);

            await dlq.InsertAsync(new DeadLetterMessage(idB, Guid.NewGuid(), "t", ReadOnlyMemory<byte>.Empty, null, null, ReadOnlyMemory<byte>.Empty, t0, t0, 1, "r", "e"), txCtx);
            // Repeat same id inside same tx -> exists check skips duplicate Add
            await dlq.InsertAsync(new DeadLetterMessage(idB, Guid.NewGuid(), "t", ReadOnlyMemory<byte>.Empty, null, null, ReadOnlyMemory<byte>.Empty, t0, t0, 1, "r", "e"), txCtx);
            await tx.CommitAsync();
        }
        (await dlq.GetAsync(10)).Should().ContainSingle(x => x.Id == idB);
        (await dlq.GetAsync(limit: 0)).Should().BeEmpty();
        (await dlq.GetAsync(limit: -1)).Should().BeEmpty();

        // Duplicate outside tx hits alreadyExists early return without calling SaveChangesAsync
        var scBeforeDup = dlqInterceptor.SaveChangesCount;
        await dlq.InsertAsync(new DeadLetterMessage(idB, Guid.NewGuid(), "t", ReadOnlyMemory<byte>.Empty, null, null, ReadOnlyMemory<byte>.Empty, t0, t0, 1, "r", "e"), null);
        dlqInterceptor.SaveChangesCount.Should().Be(scBeforeDup);
        await dlq.InsertAsync(new DeadLetterMessage(idA, Guid.NewGuid(), "t", ReadOnlyMemory<byte>.Empty, null, null, ReadOnlyMemory<byte>.Empty, t0, t0, 1, "r", "e"), null);
        await dlq.InsertAsync(new DeadLetterMessage(idC, Guid.NewGuid(), "t", ReadOnlyMemory<byte>.Empty, null, null, ReadOnlyMemory<byte>.Empty, t0.AddMinutes(5), t0.AddMinutes(5), 1, "r", "e"), null);

        // Ordering by DeadLetteredAt then Id + limit + after boundary
        var firstTwo = await dlq.GetAsync(limit: 2);
        firstTwo.Select(x => x.Id).Should().Equal(idA, idB);

        var afterT0 = await dlq.GetAsync(limit: 10, after: t0);
        afterT0.Select(x => x.Id).Should().Equal(idC);

        // Purge exact boundary DeadLetteredAt == olderThan keeps t0, only purges < olderThan
        await dlq.PurgeAsync(t0);
        (await dlq.GetAsync(10)).Select(x => x.Id).Should().Equal(idA, idB, idC);

        await dlq.PurgeAsync(t0.AddSeconds(1));
        (await dlq.GetAsync(10)).Select(x => x.Id).Should().Equal(idC);

        await dlq.DeleteAsync(idC);
        (await dlq.GetAsync(10)).Should().BeEmpty();
    }

    [Fact]
    public async Task OutboxRepository_BoundariesOrderingBackoffReclaimPurgeConcurrencyAndTxResolution_Covered()
    {
        await using var keepAlive = new SqliteConnection($"Data Source=forensic_ef_repo_{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await keepAlive.OpenAsync();

        var now = new DateTimeOffset(2026, 10, 2, 12, 0, 0, TimeSpan.Zero);
        var clock = new FakeTimeProvider(now);
        var interceptor = new TestSaveChangesInterceptor();

        var services = new ServiceCollection();
        services.AddSingleton(interceptor);
        services.AddDbContext<TestDbContext>((sp, o) => o.UseSqlite(keepAlive.ConnectionString).AddInterceptors(sp.GetRequiredService<TestSaveChangesInterceptor>()));
        services.AddSingleton<TimeProvider>(clock);
        services.Configure<OutboxRuntimeOptions>(o =>
        {
            o.InstanceId = "ef-w1";
            o.DeleteOnDispatch = false;
            o.MaxMessageAge = TimeSpan.FromMinutes(30);
            o.MaxRetryCount = 2;
            o.MaxBackoffSeconds = 100000;
            o.ReclaimBatchLimit = 1;
        });
        services.AddOutboxEntityFrameworkCore<TestDbContext>();
        await using var sp = services.BuildServiceProvider();

        using (var initScope = sp.CreateScope())
        {
            await initScope.ServiceProvider.GetRequiredService<TestDbContext>().Database.EnsureCreatedAsync();
        }

        var repo = sp.GetRequiredService<IOutboxRepository>();
        (await repo.FetchPendingAsync(0)).Should().BeEmpty();
        (await repo.PurgeDispatchedMessagesAsync(now, 0)).Should().Be(0);
        (await repo.ReclaimStaleMessagesAsync(TimeSpan.FromMinutes(1))).Should().Be(0);
        await Assert.ThrowsAsync<ArgumentNullException>(() => repo.MarkAsDispatchedAsync(null!).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => repo.RenewLeaseAsync(null!, TimeSpan.FromMinutes(1)).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => repo.ReleaseInFlightAsync(null!).AsTask());
        await repo.ReleaseInFlightAsync(Array.Empty<OutboxMessage>());

        var minCreated = now - TimeSpan.FromMinutes(30);
        var id1 = new Guid("00000000-0000-0000-0000-000000000010");
        var id2 = new Guid("00000000-0000-0000-0000-000000000020");
        var idTooOld = new Guid("00000000-0000-0000-0000-000000000005");

        // FlushImmediately with IRelationalOutboxTransactionContext + Empty batch no-op
        await using (var rawConn = new SqliteConnection(keepAlive.ConnectionString))
        {
            await rawConn.OpenAsync();
            await using var rawTx = await rawConn.BeginTransactionAsync();
            var relTx = rawTx.ToOutboxContext();

            // Incompatible, disconnected, and null transaction errors
            var nullTxEx = await Assert.ThrowsAsync<InvalidOperationException>(() => repo.InsertAsync(
                new OutboxMessage(id1, "t", new byte[] { 1 }, null, null, ReadOnlyMemory<byte>.Empty, now, null, null, OutboxMessageStatus.Pending, 0, null),
                Substitute.For<IOutboxTransactionContext>()).AsTask());
            nullTxEx.Message.Should().Contain("does not contain an active transaction");

            // Transaction=null with scoped DbContext does NOT call SaveChangesAsync (flushImmediately=false)
            var scNullTx = interceptor.SaveChangesCount;
            await repo.InsertAsync(new OutboxMessage(Guid.NewGuid(), "unsaved", new byte[] { 1 }, null, null, ReadOnlyMemory<byte>.Empty, minCreated.AddMinutes(-99), null, null, OutboxMessageStatus.Pending, 0, null), null!);
            interceptor.SaveChangesCount.Should().Be(scNullTx);

            var badCtx = Substitute.For<IOutboxTransactionContext>();
            badCtx.Connection.Returns("not-a-dbcontext");
            badCtx.Transaction.Returns(new object());
            var incompatEx = await Assert.ThrowsAsync<InvalidOperationException>(() => repo.InsertAsync(
                new OutboxMessage(id1, "t", new byte[] { 1 }, null, null, ReadOnlyMemory<byte>.Empty, now, null, null, OutboxMessageStatus.Pending, 0, null),
                badCtx).AsTask());
            incompatEx.Message.Should().Contain("Incompatible transaction context");

            using (var txScope = sp.CreateScope())
            {
                var scopedDb = txScope.ServiceProvider.GetRequiredService<TestDbContext>();
                scopedDb.Database.SetDbConnection(rawConn);
                var scopedRepo = txScope.ServiceProvider.GetRequiredService<IOutboxRepository>();
                var scEmpty = interceptor.SaveChangesCount;
                await scopedRepo.InsertBatchAsync(ReadOnlyMemory<OutboxMessage>.Empty, relTx);
                interceptor.SaveChangesCount.Should().Be(scEmpty);

                // DbContext tx path sets flushImmediately=false (does not call SaveChangesAsync inside InsertAsync/InsertBatchAsync)
                var dbTxCtx = Substitute.For<IOutboxTransactionContext>();
                dbTxCtx.Connection.Returns(scopedDb);
                dbTxCtx.Transaction.Returns(new object());
                await scopedRepo.InsertAsync(new OutboxMessage(Guid.NewGuid(), "unflushed", new byte[] { 1 }, null, null, ReadOnlyMemory<byte>.Empty, now, null, null, OutboxMessageStatus.Pending, 0, null), dbTxCtx);
                interceptor.SaveChangesCount.Should().Be(scEmpty);
                scopedDb.ChangeTracker.Clear();

                await scopedRepo.InsertAsync(new OutboxMessage(id2, "t", new byte[] { 1 }, null, null, ReadOnlyMemory<byte>.Empty, minCreated, null, now, OutboxMessageStatus.Pending, 0, null), relTx);
                interceptor.SaveChangesCount.Should().Be(scEmpty + 1);
                await scopedRepo.InsertBatchAsync(new[]
                {
                    new OutboxMessage(id1, "t", new byte[] { 1 }, null, null, ReadOnlyMemory<byte>.Empty, minCreated, null, now, OutboxMessageStatus.Pending, 0, null),
                    new OutboxMessage(idTooOld, "t", new byte[] { 1 }, null, null, ReadOnlyMemory<byte>.Empty, minCreated.AddTicks(-1), null, null, OutboxMessageStatus.Pending, 0, null)
                }, relTx);
                interceptor.SaveChangesCount.Should().Be(scEmpty + 2);
            }

            await rawTx.CommitAsync();

            var disconnectedEx = await Assert.ThrowsAsync<InvalidOperationException>(() => repo.InsertAsync(
                new OutboxMessage(id1, "t", new byte[] { 1 }, null, null, ReadOnlyMemory<byte>.Empty, now, null, null, OutboxMessageStatus.Pending, 0, null),
                relTx).AsTask());
            disconnectedEx.Message.Should().Contain("completed or disconnected");
        }

        // FetchPendingAsync(0) when DB actually has pending rows still returns empty; distinct CreatedAt sorts ascending
        (await repo.FetchPendingAsync(0)).Should().BeEmpty();
        var fetched = await repo.FetchPendingAsync(10);
        fetched.Select(x => x.Id).Should().Equal(id1, id2);

        // RenewLeaseAsync empty & validation message check; zero SaveChanges on empty/0-match across MarkAsFailed/RenewLease/ReleaseInFlight/Reclaim/Purge
        var renewZeroEx = await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => repo.RenewLeaseAsync(Array.Empty<OutboxMessage>(), TimeSpan.Zero).AsTask());
        renewZeroEx.Message.Should().Contain("Lease extension must be greater than TimeSpan.Zero");
        var scIdle = interceptor.SaveChangesCount;
        await repo.ReleaseInFlightAsync(Array.Empty<OutboxMessage>());
        (await repo.RenewLeaseAsync(Array.Empty<OutboxMessage>(), TimeSpan.FromMinutes(1))).Should().Be(0);
        await repo.MarkAsFailedAsync(new[] { fetched[0] with { Id = Guid.NewGuid() } }, "none", false);
        (await repo.RenewLeaseAsync(new[] { fetched[0] with { Id = Guid.NewGuid() } }, TimeSpan.FromMinutes(1))).Should().Be(0);
        await repo.ReleaseInFlightAsync(new[] { fetched[0] with { Id = Guid.NewGuid() } });
        (await repo.ReclaimStaleMessagesAsync(TimeSpan.FromDays(99))).Should().Be(0);
        (await repo.PurgeDispatchedMessagesAsync(now.AddDays(-99), 10)).Should().Be(0);
        interceptor.SaveChangesCount.Should().Be(scIdle);

        // RenewLeaseAsync with non-existent id returns 0 without failing; ConcurrencyException caught
        (await repo.RenewLeaseAsync(new[] { fetched[0] with { Id = Guid.NewGuid() } }, TimeSpan.FromMinutes(1))).Should().Be(0);
        interceptor.ThrowConcurrencyException = true;
        (await repo.RenewLeaseAsync(fetched, TimeSpan.FromMinutes(1))).Should().Be(0);
        await repo.MarkAsFailedAsync(fetched, "err", isDeadLetter: false);
        await repo.ReleaseInFlightAsync(fetched);
        interceptor.ThrowConcurrencyException = false;

        // ReleaseInFlightAsync preserves existing DeliverAt when deliverAt=null; ignores non-existent ids cleanly
        await repo.ReleaseInFlightAsync(new[] { fetched[0] with { Id = Guid.NewGuid() } });
        await repo.ReleaseInFlightAsync(new[] { fetched[0] }, deliverAt: null);
        (await repo.GetMessageAsync(id1))!.DeliverAt.Should().Be(now);

        // MarkAsFailedAsync backoff capping (RetryCount=0->20s; RetryCount=15->40960s via Math.Min(count, 11) * 10)
        var reFetched = await repo.FetchPendingAsync(10);
        var unknownMsg = reFetched[0] with { Id = Guid.NewGuid() };
        var zeroFencePending = reFetched[0] with { Id = id1, FencingToken = 0 };
        await repo.MarkAsFailedAsync(new[] { unknownMsg, reFetched[0] }, "err1", isDeadLetter: false);
        var afterFail = await repo.GetMessageAsync(id1);
        afterFail!.RetryCount.Should().Be(1);
        afterFail.DeliverAt.Should().Be(now.AddSeconds(Math.Pow(2, 1) * 10.0));

        // Force high RetryCount = 15 on id2 via failed transition to verify exponent cap (2^12 * 10 = 40960) and MarkAsFailedAsync with fence=0 on Failed state
        using (var boostScope = sp.CreateScope())
        {
            var db = boostScope.ServiceProvider.GetRequiredService<TestDbContext>();
            var ent = await db.Messages.FindAsync(id2);
            ent!.RetryCount = 14;
            ent.State = (int)OutboxMessageStatus.Failed;
            await db.SaveChangesAsync();
        }
        await repo.MarkAsFailedAsync(new[] { zeroFencePending with { Id = id2 } }, "err-cap", isDeadLetter: false);
        var afterCap = await repo.GetMessageAsync(id2);
        afterCap!.RetryCount.Should().Be(15);
        afterCap.DeliverAt.Should().Be(now.AddSeconds(Math.Pow(2, 11) * 10.0));

        // ReclaimStaleMessagesAsync exact boundary (threshold == UpdatedAt NOT reclaimed), ReclaimBatchLimit=1, dead-letter poison threshold (RetryCount >= MaxRetryCount)
        using (var resetScope = sp.CreateScope())
        {
            var db = resetScope.ServiceProvider.GetRequiredService<TestDbContext>();
            var e1 = await db.Messages.FindAsync(id1);
            var e2 = await db.Messages.FindAsync(id2);
            e1!.State = (int)OutboxMessageStatus.InFlight;
            e1.UpdatedAt = now.AddMinutes(-5);
            e1.RetryCount = 1; // becomes 2 == MaxRetryCount -> DeadLettered!
            e2!.State = (int)OutboxMessageStatus.InFlight;
            e2.UpdatedAt = now.AddMinutes(-6);
            e2.RetryCount = 0; // becomes 1 < MaxRetryCount -> Pending!
            await db.SaveChangesAsync();
        }

        // threshold = now - 5m => e1.UpdatedAt == threshold (excluded!), only e2 reclaimed (1)
        (await repo.ReclaimStaleMessagesAsync(TimeSpan.FromMinutes(5))).Should().Be(1);
        clock.Advance(TimeSpan.FromSeconds(1)); // now e1.UpdatedAt < threshold
        interceptor.ThrowConcurrencyException = true;
        (await repo.ReclaimStaleMessagesAsync(TimeSpan.FromMinutes(5))).Should().Be(0);
        interceptor.ThrowConcurrencyException = false;

        (await repo.ReclaimStaleMessagesAsync(TimeSpan.FromMinutes(5))).Should().Be(1);
        var poison = await repo.GetMessageAsync(id1);
        poison!.Status.Should().Be(OutboxMessageStatus.DeadLettered);
        poison.Error.Should().Contain("Dead-lettered: Maximum retry limit exceeded");

        // PurgeDispatchedAsync on SQLite with boundary ProcessedAt == cutoff, CreatedAt ordering, null ProcessedAt boundary, and ProcessedAt >= cutoff with old CreatedAt
        Guid oldestPurgedId;
        Guid newerPurgedId;
        using (var dispScope = sp.CreateScope())
        {
            var db = dispScope.ServiceProvider.GetRequiredService<TestDbContext>();
            oldestPurgedId = Guid.NewGuid();
            newerPurgedId = Guid.NewGuid();
            db.Messages.AddRange(
                new EntityFrameworkCore.Entities.OutboxMessageEntity { Id = oldestPurgedId, MessageType = "t", Payload = [1], CreatedAt = now.AddHours(-4), ProcessedAt = now.AddHours(-2), State = 2 },
                new EntityFrameworkCore.Entities.OutboxMessageEntity { Id = newerPurgedId, MessageType = "t", Payload = [1], CreatedAt = now.AddHours(-3), ProcessedAt = null, State = 2 },
                new EntityFrameworkCore.Entities.OutboxMessageEntity { Id = Guid.NewGuid(), MessageType = "t", Payload = [1], CreatedAt = now.AddHours(-5), ProcessedAt = now.AddHours(1), State = 2 },
                new EntityFrameworkCore.Entities.OutboxMessageEntity { Id = Guid.NewGuid(), MessageType = "t", Payload = [1], CreatedAt = now.AddHours(-1), ProcessedAt = null, State = 2 },
                new EntityFrameworkCore.Entities.OutboxMessageEntity { Id = Guid.NewGuid(), MessageType = "t", Payload = [1], CreatedAt = now.AddHours(-1), ProcessedAt = now.AddHours(-1), State = 2 });
            await db.SaveChangesAsync();
        }

        // cutoff = now - 1h => oldest (-4h) purged first; newer (-3h) second; ProcessedAt=+1h (with -5h CreatedAt) & null ProcessedAt at exact cutoff (-1h) & ProcessedAt==-1h ALL kept!
        (await repo.PurgeDispatchedMessagesAsync(now.AddHours(-1), batchSize: 1)).Should().Be(1);
        (await repo.GetMessageAsync(oldestPurgedId)).Should().BeNull();
        (await repo.GetMessageAsync(newerPurgedId)).Should().NotBeNull();
        (await repo.PurgeDispatchedMessagesAsync(now.AddHours(-1), batchSize: 10)).Should().Be(1);
        (await repo.PurgeDispatchedMessagesAsync(now.AddHours(-1), batchSize: 10)).Should().Be(0);

        // Separate high ReclaimBatchLimit & ReclaimBatchLimit=0 repo to kill exact threshold<=boundary and limit fallback
        var sc2 = new ServiceCollection();
        sc2.AddDbContext<TestDbContext>(o => o.UseSqlite(keepAlive.ConnectionString));
        sc2.AddSingleton<TimeProvider>(clock);
        sc2.Configure<OutboxRuntimeOptions>(o => { o.ReclaimBatchLimit = 0; o.MaxRetryCount = 5; });
        sc2.AddOutboxEntityFrameworkCore<TestDbContext>();
        await using var sp2 = sc2.BuildServiceProvider();
        var repoNoLimit = sp2.GetRequiredService<IOutboxRepository>();
        using (var seed2 = sp2.CreateScope())
        {
            var db2 = seed2.ServiceProvider.GetRequiredService<TestDbContext>();
            db2.Messages.AddRange(
                new EntityFrameworkCore.Entities.OutboxMessageEntity { Id = Guid.NewGuid(), MessageType = "s1", Payload = [1], CreatedAt = clock.GetUtcNow().AddMinutes(-6), UpdatedAt = clock.GetUtcNow().AddMinutes(-6), State = 1 },
                new EntityFrameworkCore.Entities.OutboxMessageEntity { Id = Guid.NewGuid(), MessageType = "s2", Payload = [1], CreatedAt = clock.GetUtcNow().AddMinutes(-5), UpdatedAt = clock.GetUtcNow().AddMinutes(-5), State = 1 });
            await db2.SaveChangesAsync();
        }
        // Only s1 (-6m) reclaimed, s2 (-5m == threshold) NOT reclaimed! And ReclaimBatchLimit=0 uses 1000 instead of 0!
        (await repoNoLimit.ReclaimStaleMessagesAsync(TimeSpan.FromMinutes(5))).Should().Be(1);

        // Distinct CreatedAt ordering (OrderBy vs OrderByDescending) + ReclaimBatchLimit=1 cap with 2 reclaimable rows + DbContext non-TDbContext branch + relTx ReferenceEquals branch
        await using var rawConn2 = new SqliteConnection(keepAlive.ConnectionString);
        await rawConn2.OpenAsync();
        var interceptor3 = new TestSaveChangesInterceptor();
        var sc3 = new ServiceCollection();
        sc3.AddSingleton(interceptor3);
        sc3.AddDbContext<TestDbContext>((s, o) => o.UseSqlite(rawConn2).AddInterceptors(s.GetRequiredService<TestSaveChangesInterceptor>()));
        sc3.AddSingleton<TimeProvider>(clock);
        sc3.Configure<OutboxRuntimeOptions>(o => { o.ReclaimBatchLimit = 1; o.MaxRetryCount = 5; });
        sc3.AddOutboxEntityFrameworkCore<TestDbContext>();
        await using var sp3 = sc3.BuildServiceProvider();
        var repo3 = sp3.GetRequiredService<IOutboxRepository>();

        // 1. relTx sharing exact rawConn2 hits line 631 UseTransactionAsync + 632 flushImmediately=true
        var olderId = Guid.NewGuid();
        var newerId = Guid.NewGuid();
        await using (var tx3 = await rawConn2.BeginTransactionAsync())
        {
            var scBeforeRel = interceptor3.SaveChangesCount;
            await repo3.InsertAsync(new OutboxMessage(newerId, "t", new byte[] { 1 }, null, null, ReadOnlyMemory<byte>.Empty, clock.GetUtcNow().AddMinutes(-1), null, null, OutboxMessageStatus.Pending, 0, null), tx3.ToOutboxContext());
            await repo3.InsertAsync(new OutboxMessage(olderId, "t", new byte[] { 1 }, null, null, ReadOnlyMemory<byte>.Empty, clock.GetUtcNow().AddMinutes(-10), null, null, OutboxMessageStatus.Pending, 0, null), tx3.ToOutboxContext());
            interceptor3.SaveChangesCount.Should().Be(scBeforeRel + 2);
            await tx3.CommitAsync();
        }

        // Different DbContext type (not TestDbContext) hits line 640-642 flushImmediately=false
        var otherOpts = new DbContextOptionsBuilder<OtherDummyDbContext>().UseInMemoryDatabase(Guid.NewGuid().ToString("N")).Options;
        await using (var otherCtx = new OtherDummyDbContext(otherOpts))
        {
            var otherTxCtx = Substitute.For<IOutboxTransactionContext>();
            otherTxCtx.Connection.Returns(otherCtx);
            otherTxCtx.Transaction.Returns(new object());
            var scBeforeOther = interceptor3.SaveChangesCount;
            await repo3.InsertAsync(new OutboxMessage(Guid.NewGuid(), "t", new byte[] { 1 }, null, null, ReadOnlyMemory<byte>.Empty, clock.GetUtcNow(), null, null, OutboxMessageStatus.Pending, 0, null), otherTxCtx);
            interceptor3.SaveChangesCount.Should().Be(scBeforeOther);
        }

        // FetchPending ordering with distinct CreatedAt values; ReleaseInFlightAsync with explicit deliverAt sets DeliverAt
        using (var delScope = sp3.CreateScope())
        {
            var dbDel = delScope.ServiceProvider.GetRequiredService<TestDbContext>();
            var staleRows = await dbDel.Messages.Where(m => m.Id != olderId && m.Id != newerId).ToListAsync();
            dbDel.Messages.RemoveRange(staleRows);
            await dbDel.SaveChangesAsync();
        }

        var orderedTwo = await repo3.FetchPendingAsync(10);
        orderedTwo.Select(x => x.Id).Should().Equal(olderId, newerId);

        var relDeliverAt = clock.GetUtcNow().AddMinutes(45);
        await repo3.ReleaseInFlightAsync(new[] { orderedTwo[0] }, deliverAt: relDeliverAt);
        (await repo3.GetMessageAsync(olderId))!.DeliverAt.Should().Be(relDeliverAt);

        // Two stale rows with ReclaimBatchLimit=1 must reclaim ONLY 1 (kills (false ? limit : 1000))
        await using (var cmdStale = rawConn2.CreateCommand())
        {
            cmdStale.CommandText = "UPDATE messages SET state = 1, updated_at = '2020-01-01T00:00:00.0000000+00:00';";
            await cmdStale.ExecuteNonQueryAsync();
        }
        (await repo3.ReclaimStaleMessagesAsync(TimeSpan.FromMinutes(1))).Should().Be(1);
    }

    private sealed class OtherDummyDbContext(DbContextOptions<OtherDummyDbContext> options) : DbContext(options)
    {
    }
}
