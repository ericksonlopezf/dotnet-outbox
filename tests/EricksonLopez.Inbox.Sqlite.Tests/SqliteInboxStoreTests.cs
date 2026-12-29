// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Inbox.Persistence;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Inbox.Sqlite.Tests;

[Trait("Category", "Unit")]
public sealed class SqliteInboxStoreTests
{
    private static string CreateSharedMemoryConnectionString() =>
        $"Data Source=file:inbox_sqlite_{Guid.NewGuid():N}?mode=memory&cache=shared";

    [Fact]
    public void OptionsAndConstructors_ValidateGuardsAndIdentifiers()
    {
        var options = new SqliteInboxOptions();
        options.ConnectionString.Should().BeNull();
        options.TableName.Should().Be("inbox_messages");

        Action nullOptions = () => _ = new SqliteInboxStore((SqliteInboxOptions)null!);
        nullOptions.Should().Throw<ArgumentNullException>().WithParameterName("options");

        Action nullFactory = () => _ = new SqliteInboxStore((Func<SqliteConnection>)null!);
        nullFactory.Should().Throw<ArgumentNullException>().WithParameterName("connectionFactory");

        Action badTable = () => _ = new SqliteInboxStore(new SqliteInboxOptions { TableName = "inbox;DROP TABLE x;--" });
        badTable.Should().Throw<ArgumentException>();

        Action emptyTable = () => _ = new SqliteInboxStore(new SqliteInboxOptions { TableName = " " });
        emptyTable.Should().Throw<ArgumentException>();
    }

    [Fact]
    public async Task LiveSqlite_ScenarioA_Claimed_Then_CompleteAsync_Then_AlreadyCompleted()
    {
        var cs = CreateSharedMemoryConnectionString();
        await using var keepAlive = new SqliteConnection(cs);
        await keepAlive.OpenAsync();

        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 14, 12, 0, 0, TimeSpan.Zero));
        var store = new SqliteInboxStore(new SqliteInboxOptions { ConnectionString = cs }, fakeTime);
        await store.EnsureTableCreatedAsync();

        var entry = new InboxEntry("msg-a-1", "OrdersConsumer", fakeTime.GetUtcNow());
        var claim = await store.TryClaimAsync(entry, TimeSpan.FromMinutes(5));
        claim.Should().Be(InboxClaimResult.Claimed);

        // Before CompleteAsync, HasBeenProcessedAsync must be false
        (await store.HasBeenProcessedAsync("msg-a-1", "OrdersConsumer")).Should().BeFalse();

        var completed = await store.CompleteAsync("msg-a-1", "OrdersConsumer");
        completed.Should().BeTrue();
        (await store.CompleteAsync("msg-a-1", "OrdersConsumer")).Should().BeFalse();

        (await store.HasBeenProcessedAsync("msg-a-1", "OrdersConsumer")).Should().BeTrue();

        // ReleaseAsync must never delete a Completed entry
        (await store.ReleaseAsync("msg-a-1", "OrdersConsumer")).Should().BeFalse();

        // Subsequent redeliveries (even hours later) must return AlreadyCompleted
        fakeTime.Advance(TimeSpan.FromHours(3));
        var replay = await store.TryClaimAsync(new InboxEntry("msg-a-1", "OrdersConsumer", fakeTime.GetUtcNow()), TimeSpan.FromMinutes(5));
        replay.Should().Be(InboxClaimResult.AlreadyCompleted);
    }

    [Fact]
    public async Task LiveSqlite_ScenarioB_ConcurrentDeliveryWhileLeaseActive_ReturnsAlreadyInProgress()
    {
        var cs = CreateSharedMemoryConnectionString();
        await using var keepAlive = new SqliteConnection(cs);
        await keepAlive.OpenAsync();

        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 14, 12, 0, 0, TimeSpan.Zero));
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(fakeTime);
        services.AddInbox(o => o.ClaimLeaseDuration = TimeSpan.FromMinutes(5));
        services.AddSqliteInbox(cs);

        using var sp = services.BuildServiceProvider();
        var sqliteStore = sp.GetRequiredService<SqliteInboxStore>();
        await sqliteStore.EnsureTableCreatedAsync();
        var filter = sp.GetRequiredService<IInboxConsumerFilter>();

        var worker1InsideHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseWorker1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var worker1 = filter.ExecuteIdempotentlyAsync(
            "msg-b-1",
            "BillingConsumer",
            async _ =>
            {
                worker1InsideHandler.TrySetResult();
                await releaseWorker1.Task;
            }).AsTask();

        await worker1InsideHandler.Task;
        fakeTime.Advance(TimeSpan.FromMinutes(2));

        // Direct store check returns AlreadyInProgress
        var directAttempt = await sqliteStore.TryClaimAsync(
            new InboxEntry("msg-b-1", "BillingConsumer", fakeTime.GetUtcNow()),
            TimeSpan.FromMinutes(5));
        directAttempt.Should().Be(InboxClaimResult.AlreadyInProgress);

        // Consumer filter throws InboxMessageInProgressException
        Func<Task> worker2 = async () => await filter.ExecuteIdempotentlyAsync(
            "msg-b-1",
            "BillingConsumer",
            _ => ValueTask.CompletedTask);
        await worker2.Should().ThrowAsync<InboxMessageInProgressException>();

        releaseWorker1.TrySetResult();
        (await worker1).Should().BeTrue();
    }

    [Fact]
    public async Task LiveSqlite_ScenarioC_ExpiredLeaseSteal_ReturnsClaimed()
    {
        var cs = CreateSharedMemoryConnectionString();
        await using var keepAlive = new SqliteConnection(cs);
        await keepAlive.OpenAsync();

        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 14, 12, 0, 0, TimeSpan.Zero));
        var store = new SqliteInboxStore(new SqliteInboxOptions { ConnectionString = cs }, fakeTime);
        await store.EnsureTableCreatedAsync();

        var lease = TimeSpan.FromMinutes(5);
        var firstClaim = await store.TryClaimAsync(new InboxEntry("msg-c-1", "InventoryConsumer", fakeTime.GetUtcNow()), lease);
        firstClaim.Should().Be(InboxClaimResult.Claimed);

        // 4m59s -> still active -> AlreadyInProgress
        fakeTime.Advance(TimeSpan.FromMinutes(4) + TimeSpan.FromSeconds(59));
        var activeAttempt = await store.TryClaimAsync(new InboxEntry("msg-c-1", "InventoryConsumer", fakeTime.GetUtcNow()), lease);
        activeAttempt.Should().Be(InboxClaimResult.AlreadyInProgress);

        // +2s (total 5m01s > 5m lease) -> lease expired -> stolen atomically -> Claimed!
        fakeTime.Advance(TimeSpan.FromSeconds(2));
        var stolenClaim = await store.TryClaimAsync(new InboxEntry("msg-c-1", "InventoryConsumer", fakeTime.GetUtcNow()), lease);
        stolenClaim.Should().Be(InboxClaimResult.Claimed);

        // New lease is now active for another 5m
        fakeTime.Advance(TimeSpan.FromMinutes(2));
        var postStealDup = await store.TryClaimAsync(new InboxEntry("msg-c-1", "InventoryConsumer", fakeTime.GetUtcNow()), lease);
        postStealDup.Should().Be(InboxClaimResult.AlreadyInProgress);
    }

    [Fact]
    public async Task LiveSqlite_ScenarioD_HandlerException_ReleasesClaim_AndImmediateRetrySucceeds()
    {
        var cs = CreateSharedMemoryConnectionString();
        await using var keepAlive = new SqliteConnection(cs);
        await keepAlive.OpenAsync();

        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 14, 12, 0, 0, TimeSpan.Zero));
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(fakeTime);
        services.AddInbox();
        services.AddSqliteInbox(cs);

        using var sp = services.BuildServiceProvider();
        await sp.GetRequiredService<SqliteInboxStore>().EnsureTableCreatedAsync();
        var filter = sp.GetRequiredService<IInboxConsumerFilter>();

        int attempts = 0;
        Func<Task> failingDelivery = async () => await filter.ExecuteIdempotentlyAsync(
            "msg-d-1",
            "ShippingConsumer",
            _ =>
            {
                attempts++;
                throw new InvalidOperationException("transient network glitch");
            });

        await failingDelivery.Should().ThrowAsync<InvalidOperationException>();
        attempts.Should().Be(1);

        // Without advancing the clock at all, immediate redelivery must succeed (Claimed -> Completed)
        var retryHandled = await filter.ExecuteIdempotentlyAsync(
            "msg-d-1",
            "ShippingConsumer",
            _ =>
            {
                attempts++;
                return ValueTask.CompletedTask;
            });

        retryHandled.Should().BeTrue();
        attempts.Should().Be(2);
        (await sp.GetRequiredService<IInboxStore>().HasBeenProcessedAsync("msg-d-1", "ShippingConsumer")).Should().BeTrue();
    }

    [Fact]
    public async Task LiveSqlite_ScenarioE_SharedDbTransactionRollback_RollsBackBothClaimAndCompletion()
    {
        var cs = CreateSharedMemoryConnectionString();
        await using var keepAlive = new SqliteConnection(cs);
        await keepAlive.OpenAsync();

        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 14, 12, 0, 0, TimeSpan.Zero));
        var store = new SqliteInboxStore(new SqliteInboxOptions { ConnectionString = cs }, fakeTime);
        await store.EnsureTableCreatedAsync();

        await using (var txConn = new SqliteConnection(cs))
        {
            await txConn.OpenAsync();
            await using var dbTx = await txConn.BeginTransactionAsync();
            var txCtx = dbTx.ToInboxContext();

            var claimResult = await store.TryClaimAsync(
                new InboxEntry("msg-e-1", "TransactionalConsumer", fakeTime.GetUtcNow()),
                TimeSpan.FromMinutes(5),
                txCtx);
            claimResult.Should().Be(InboxClaimResult.Claimed);

            var completedInTx = await store.CompleteAsync("msg-e-1", "TransactionalConsumer", txCtx);
            completedInTx.Should().BeTrue();

            // Rollback the shared transaction!
            await dbTx.RollbackAsync();
        }

        // Neither the claim nor completion survived the rollback!
        (await store.HasBeenProcessedAsync("msg-e-1", "TransactionalConsumer")).Should().BeFalse();

        var freshClaimAfterRollback = await store.TryClaimAsync(
            new InboxEntry("msg-e-1", "TransactionalConsumer", fakeTime.GetUtcNow()),
            TimeSpan.FromMinutes(5));
        freshClaimAfterRollback.Should().Be(InboxClaimResult.Claimed);
    }

    [Fact]
    public async Task LiveSqlite_PurgeExpiredEntriesAsync_DeletesStrictlyOlderCompletedEntriesOnly()
    {
        var cs = CreateSharedMemoryConnectionString();
        await using var keepAlive = new SqliteConnection(cs);
        await keepAlive.OpenAsync();

        var store = new SqliteInboxStore(new SqliteInboxOptions { ConnectionString = cs });
        await store.EnsureTableCreatedAsync();

        var cutoff = new DateTimeOffset(2026, 12, 14, 10, 0, 0, TimeSpan.Zero);

        await store.TryClaimAsync(new InboxEntry("old-completed", "c1", cutoff.AddMinutes(-10)), TimeSpan.FromMinutes(5));
        await store.CompleteAsync("old-completed", "c1");

        await store.TryClaimAsync(new InboxEntry("old-inprogress", "c1", cutoff.AddMinutes(-10)), TimeSpan.FromMinutes(5));

        await store.TryClaimAsync(new InboxEntry("new-completed", "c1", cutoff.AddMinutes(1)), TimeSpan.FromMinutes(5));
        await store.CompleteAsync("new-completed", "c1");

        var deleted = await store.PurgeExpiredEntriesAsync(cutoff);
        deleted.Should().Be(1);

        (await store.HasBeenProcessedAsync("old-completed", "c1")).Should().BeFalse();
        (await store.HasBeenProcessedAsync("new-completed", "c1")).Should().BeTrue();
        (await store.CompleteAsync("old-inprogress", "c1")).Should().BeTrue();
    }

    [Fact]
    public async Task ValidationAndServiceRegistration_HandleAllErrorPathsAndOverloads()
    {
        var unconfigured = new SqliteInboxStore();
        var now = DateTimeOffset.UtcNow;

        Func<Task> nullEntry = async () => await unconfigured.TryClaimAsync(null!, TimeSpan.FromMinutes(1));
        await nullEntry.Should().ThrowAsync<ArgumentNullException>();

        Func<Task> zeroLease = async () => await unconfigured.TryClaimAsync(new InboxEntry("m", "c", now), TimeSpan.Zero);
        await zeroLease.Should().ThrowAsync<ArgumentOutOfRangeException>();

        Func<Task> noConn = async () => await unconfigured.TryClaimAsync(new InboxEntry("m", "c", now), TimeSpan.FromMinutes(1));
        await noConn.Should().ThrowAsync<InvalidOperationException>();

        var wrongTx = new DbInboxTransactionContext(Substitute.For<DbConnection>(), Substitute.For<DbTransaction>());
        Func<Task> badTx = async () => await unconfigured.CompleteAsync("m", "c", wrongTx);
        await badTx.Should().ThrowAsync<InvalidOperationException>();

        var nullFactoryStore = new SqliteInboxStore(() => null!);
        Func<Task> nullFactory = async () => await nullFactoryStore.HasBeenProcessedAsync("m", "c");
        await nullFactory.Should().ThrowAsync<InvalidOperationException>();

        var s1 = new ServiceCollection();
        s1.AddSqliteInbox();
        using var sp1 = s1.BuildServiceProvider();
        sp1.GetRequiredService<IInboxStore>().Should().BeOfType<SqliteInboxStore>();

        var cs = CreateSharedMemoryConnectionString();
        await using var keepAlive = new SqliteConnection(cs);
        await keepAlive.OpenAsync();

        var s2 = new ServiceCollection();
        s2.AddSqliteInbox(_ => new SqliteConnection(cs), o => o.TableName = "factory_inbox");
        using var sp2 = s2.BuildServiceProvider();
        var factoryStore = sp2.GetRequiredService<SqliteInboxStore>();
        sp2.GetRequiredService<IOptions<SqliteInboxOptions>>().Value.TableName.Should().Be("factory_inbox");
        await factoryStore.EnsureTableCreatedAsync();
        (await factoryStore.TryClaimAsync(new InboxEntry("m1", "c1", now), TimeSpan.FromMinutes(5))).Should().Be(InboxClaimResult.Claimed);
    }

    [Fact]
    public async Task ServiceCollectionExtensions_NullGuardsOptionsAndFactoryOverloads_KillAllGuardAndOptionMutants()
    {
        Action nullSvc1 = () => ((IServiceCollection)null!).AddSqliteInbox();
        nullSvc1.Should().Throw<ArgumentNullException>().WithParameterName("services")
            .Which.StackTrace.Should().NotContain("OptionsServiceCollectionExtensions");

        Action nullSvc2 = () => ((IServiceCollection)null!).AddSqliteInbox("Data Source=:memory:");
        nullSvc2.Should().Throw<ArgumentNullException>().WithParameterName("services")
            .Which.StackTrace.Should().NotContain("OptionsServiceCollectionExtensions");

        Action wsConnStr = () => new ServiceCollection().AddSqliteInbox("   ");
        wsConnStr.Should().Throw<ArgumentException>().WithParameterName("connectionString");

        Action nullSvc3 = () => ((IServiceCollection)null!).AddSqliteInbox(_ => new SqliteConnection());
        nullSvc3.Should().Throw<ArgumentNullException>().WithParameterName("services")
            .Which.StackTrace.Should().NotContain("OptionsServiceCollectionExtensions");

        Action nullFactoryArg = () => new ServiceCollection().AddSqliteInbox((Func<IServiceProvider, SqliteConnection>)null!);
        nullFactoryArg.Should().Throw<ArgumentNullException>().WithParameterName("connectionFactory");

        var scNoConfigure = new ServiceCollection().AddSqliteInbox();
        using (var sp = scNoConfigure.BuildServiceProvider())
        {
            sp.GetService<IOptions<SqliteInboxOptions>>().Should().NotBeNull();
        }

        var scConnStr = new ServiceCollection().AddSqliteInbox("Data Source=:memory:", o => o.TableName = "custom_inbox_tbl");
        using (var sp = scConnStr.BuildServiceProvider())
        {
            var opts = sp.GetRequiredService<IOptions<SqliteInboxOptions>>().Value;
            opts.ConnectionString.Should().Be("Data Source=:memory:");
            opts.TableName.Should().Be("custom_inbox_tbl");
        }

        var scFactoryNoCfg = new ServiceCollection().AddSqliteInbox(_ => new SqliteConnection("Data Source=:memory:"));
        using (var sp = scFactoryNoCfg.BuildServiceProvider())
        {
            sp.GetService<IOptions<SqliteInboxOptions>>().Should().NotBeNull();
            sp.GetService<IInboxStore>().Should().NotBeNull().And.BeSameAs(sp.GetRequiredService<SqliteInboxStore>());
        }

        var badTableEx = Assert.Throws<ArgumentException>(() => new SqliteInboxStore(new SqliteInboxOptions { TableName = "bad;table" }));
        badTableEx.Message.Should().Contain("Invalid SQL identifier");
    }

    [Fact]
    public async Task SqliteInboxStore_GuardsConnectionOwnershipTimeProviderFallbackAndPurgeBatching_WorkCorrectly()
    {
        var cs = CreateSharedMemoryConnectionString();
        await using var keepAlive = new SqliteConnection(cs);
        await keepAlive.OpenAsync();

        var trackedConnections = new System.Collections.Generic.List<SqliteConnection>();
        var storeNoTime = new SqliteInboxStore(() =>
        {
            var c = new SqliteConnection(cs);
            trackedConnections.Add(c);
            return c;
        }, options: null, timeProvider: null);

        await storeNoTime.EnsureTableCreatedAsync();
        trackedConnections.Should().ContainSingle().Which.State.Should().Be(ConnectionState.Closed);
        trackedConnections.Clear();

        var t0 = new DateTimeOffset(2026, 12, 14, 12, 0, 0, TimeSpan.Zero);
        // Validation guards across TryClaimAsync, CompleteAsync, ReleaseAsync, HasBeenProcessedAsync
        (await Assert.ThrowsAsync<ArgumentException>(() => storeNoTime.TryClaimAsync(new InboxEntry(" ", "c", t0), TimeSpan.FromMinutes(1)).AsTask())).ParamName.Should().Contain("MessageId");
        (await Assert.ThrowsAsync<ArgumentException>(() => storeNoTime.TryClaimAsync(new InboxEntry("m", " ", t0), TimeSpan.FromMinutes(1)).AsTask())).ParamName.Should().Contain("ConsumerName");
        var leaseEx = await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => storeNoTime.TryClaimAsync(new InboxEntry("m", "c", t0), TimeSpan.Zero).AsTask());
        leaseEx.Message.Should().Contain("strictly greater than TimeSpan.Zero");

        await Assert.ThrowsAsync<ArgumentException>(() => storeNoTime.CompleteAsync(" ", "c").AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => storeNoTime.CompleteAsync("m", " ").AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => storeNoTime.ReleaseAsync(" ", "c").AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => storeNoTime.ReleaseAsync("m", " ").AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => storeNoTime.HasBeenProcessedAsync(" ", "c").AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => storeNoTime.HasBeenProcessedAsync("m", " ").AsTask());

        // TimeProvider null uses entry.ProcessedAt as 'now'
        (await storeNoTime.TryClaimAsync(new InboxEntry("m-notp", "c1", t0), TimeSpan.FromMinutes(5))).Should().Be(InboxClaimResult.Claimed);
        (await storeNoTime.TryClaimAsync(new InboxEntry("m-notp", "c1", t0.AddMinutes(4)), TimeSpan.FromMinutes(5))).Should().Be(InboxClaimResult.AlreadyInProgress);
        (await storeNoTime.TryClaimAsync(new InboxEntry("m-notp", "c1", t0.AddMinutes(6)), TimeSpan.FromMinutes(5))).Should().Be(InboxClaimResult.Claimed);

        // External transaction keeps connection open during ReleaseAsync; non-transactional disposes created connection
        await using (var extConn = new SqliteConnection(cs))
        {
            await extConn.OpenAsync();
            await using var extTx = (SqliteTransaction)await extConn.BeginTransactionAsync();
            var txCtx = new DbInboxTransactionContext(extConn, extTx);
            (await storeNoTime.ReleaseAsync("m-notp", "c1", txCtx)).Should().BeTrue();
            extConn.State.Should().Be(ConnectionState.Open);
            await extTx.CommitAsync();
        }

        trackedConnections.Clear();
        (await storeNoTime.HasBeenProcessedAsync("m-notp", "c1")).Should().BeFalse();
        trackedConnections.Should().ContainSingle().Which.State.Should().Be(ConnectionState.Closed);
        trackedConnections.Clear();

        // PurgeExpiredEntriesAsync multi-batch (>5000 rows) + disposes owned connection
        await using (var seedCmd = keepAlive.CreateCommand())
        {
            seedCmd.CommandText = """
                WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt WHERE x < 5001)
                INSERT INTO "inbox_messages" (message_id, consumer_name, status, locked_until, processed_at)
                SELECT 'purge-' || x, 'c1', 1, NULL, '2026-01-01T00:00:00.0000000Z' FROM cnt;
                """;
            await seedCmd.ExecuteNonQueryAsync();
        }

        var purged = await storeNoTime.PurgeExpiredEntriesAsync(new DateTimeOffset(2026, 12, 1, 0, 0, 0, TimeSpan.Zero));
        purged.Should().Be(5001);
        trackedConnections.Should().ContainSingle().Which.State.Should().Be(ConnectionState.Closed);

        Action wsSqliteCs = () => new ServiceCollection().AddSqliteInbox("   ");
        wsSqliteCs.Should().Throw<ArgumentException>().WithParameterName("connectionString");

        var ioptStore = new SqliteInboxStore(Options.Create(new SqliteInboxOptions { ConnectionString = cs, TableName = "iopt_inbox" }));
        await ioptStore.EnsureTableCreatedAsync();
        (await ioptStore.TryClaimAsync(new InboxEntry("m-iopt", "c1", t0), TimeSpan.FromMinutes(1))).Should().Be(InboxClaimResult.Claimed);

        var wsConnSqlite = new SqliteInboxStore(new SqliteInboxOptions { ConnectionString = "   " });
        (await Assert.ThrowsAsync<InvalidOperationException>(() => wsConnSqlite.CompleteAsync("m", "c").AsTask()))
            .Message.Should().Contain("No SQLite connection string");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => new SqliteInboxStore(() => null!).CompleteAsync("m", "c").AsTask()))
            .Message.Should().Contain("factory returned null");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => wsConnSqlite.CompleteAsync("m", "c", new DbInboxTransactionContext(new SqliteConnection(cs), Substitute.For<DbTransaction>())).AsTask()))
            .Message.Should().Contain("SqliteConnection and SqliteTransaction");
    }
}
