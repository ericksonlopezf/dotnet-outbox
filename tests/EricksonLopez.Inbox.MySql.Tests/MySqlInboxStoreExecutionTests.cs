// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Inbox.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using MySqlConnector;
using Xunit;

namespace EricksonLopez.Inbox.MySql.Tests;

[Trait("Category", "Unit")]
public sealed class MySqlInboxStoreExecutionTests
{
    private sealed class FixedTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => utcNow;
    }

    private sealed class PlainInboxTransactionContext(object? connection, object? transaction) : IInboxTransactionContext
    {
        public object? Connection { get; } = connection;
        public object? Transaction { get; } = transaction;
    }

    [Fact]
    public async Task TryClaimAsync_InsertStealLookupAndRetryLoopBranches_ReturnExpectedResults()
    {
        var now = new DateTimeOffset(2026, 12, 18, 13, 0, 0, TimeSpan.Zero);
        var processedAt = now.AddMinutes(-3);
        var timeProvider = new FixedTimeProvider(now);
        var lease = TimeSpan.FromMinutes(4);
        var entry = new InboxEntry("msg-1", "OrdersConsumer", processedAt);

        // 1. Insert succeeds immediately (1 command)
        var nonQueryQueue = new Queue<int>([1]);
        var conn = new FakeDbConnection(ConnectionState.Closed)
        {
            OnExecuteNonQuery = _ => nonQueryQueue.Dequeue()
        };
        var store = MySqlInboxStore.CreateForTesting(() => conn, timeProvider: timeProvider);
        (await store.TryClaimAsync(entry, lease)).Should().Be(InboxClaimResult.Claimed);
        conn.ExecutedCommands.Should().ContainSingle();
        conn.OpenAsyncCount.Should().Be(1);
        conn.DisposeAsyncCount.Should().Be(1);
        conn.ExecutedCommands[0].CommandText.Should().Contain("INSERT IGNORE INTO");
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@MessageId" && Equals(p.Value, "msg-1"));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@ConsumerName" && Equals(p.Value, "OrdersConsumer"));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@LockedUntil" && Equals(p.Value, now.Add(lease).UtcDateTime));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@ProcessedAt" && Equals(p.Value, processedAt.UtcDateTime));

        // 2. Insert returns 0, steal returns 1 -> Claimed (2 commands, open conn + plain tx)
        var stealConn = new FakeDbConnection(ConnectionState.Open)
        {
            OnExecuteNonQuery = _ => nonQueryQueue.Dequeue()
        };
        nonQueryQueue.Enqueue(0);
        nonQueryQueue.Enqueue(1);
        var stealTx = new FakeDbTransaction(stealConn);
        var noClockStore = MySqlInboxStore.CreateForTesting(() => stealConn);
        (await noClockStore.TryClaimAsync(entry, lease, new PlainInboxTransactionContext(stealConn, stealTx))).Should().Be(InboxClaimResult.Claimed);
        stealConn.ExecutedCommands.Should().HaveCount(2);
        stealConn.ExecutedCommands[0].CommandText.Should().Contain("INSERT IGNORE INTO");
        stealConn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@MessageId" && Equals(p.Value, "msg-1"));
        stealConn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@ConsumerName" && Equals(p.Value, "OrdersConsumer"));
        stealConn.ExecutedCommands[1].CommandText.Should().NotBeNullOrWhiteSpace().And.Contain("UPDATE");
        stealConn.ExecutedCommands[1].Transaction.Should().BeSameAs(stealTx);
        stealConn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "@MessageId" && Equals(p.Value, "msg-1"));
        stealConn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "@ConsumerName" && Equals(p.Value, "OrdersConsumer"));
        stealConn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "@LockedUntil" && Equals(p.Value, processedAt.Add(lease).UtcDateTime));
        stealConn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "@ProcessedAt" && Equals(p.Value, processedAt.UtcDateTime));
        stealConn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "@Now" && Equals(p.Value, processedAt.UtcDateTime));
        stealConn.DisposeAsyncCount.Should().Be(0);

        // 3. Insert 0, steal 0, lookup=1 -> AlreadyCompleted; lookup=0 -> AlreadyInProgress
        var scalarQueue = new Queue<object?>([1, 0]);
        var lookupConn = new FakeDbConnection(ConnectionState.Open)
        {
            OnExecuteNonQuery = _ => 0,
            OnExecuteScalar = _ => scalarQueue.Dequeue()
        };
        var lookupStore = MySqlInboxStore.CreateForTesting(() => lookupConn);
        (await lookupStore.TryClaimAsync(entry, lease)).Should().Be(InboxClaimResult.AlreadyCompleted);
        (await lookupStore.TryClaimAsync(entry, lease)).Should().Be(InboxClaimResult.AlreadyInProgress);
        lookupConn.OpenAsyncCount.Should().Be(1);
        lookupConn.DisposeAsyncCount.Should().Be(2);
        lookupConn.ExecutedCommands[2].CommandText.Should().Contain("SELECT `status`");
        lookupConn.ExecutedCommands[2].Parameters.Should().Contain(p => p.Name == "@MessageId" && Equals(p.Value, "msg-1"));
        lookupConn.ExecutedCommands[2].Parameters.Should().Contain(p => p.Name == "@ConsumerName" && Equals(p.Value, "OrdersConsumer"));

        // 4. First attempt DBNull on lookup -> second attempt succeeds; both attempts null -> AlreadyInProgress
        var retryQueue = new Queue<int>([0, 0, 1]);
        var retryScalars = new Queue<object?>([DBNull.Value]);
        var retryConn = new FakeDbConnection(ConnectionState.Open)
        {
            OnExecuteNonQuery = _ => retryQueue.Dequeue(),
            OnExecuteScalar = _ => retryScalars.Dequeue()
        };
        var retryStore = MySqlInboxStore.CreateForTesting(() => retryConn);
        (await retryStore.TryClaimAsync(entry, lease)).Should().Be(InboxClaimResult.Claimed);
        retryConn.ExecutedCommands.Should().HaveCount(4);

        var exhaustedConn = new FakeDbConnection(ConnectionState.Open)
        {
            OnExecuteNonQuery = _ => 0,
            OnExecuteScalar = _ => null
        };
        var exhaustedStore = MySqlInboxStore.CreateForTesting(() => exhaustedConn);
        (await exhaustedStore.TryClaimAsync(entry, lease)).Should().Be(InboxClaimResult.AlreadyInProgress);
        exhaustedConn.ExecutedCommands.Should().HaveCount(6);
    }

    [Fact]
    public async Task CompleteReleaseExistsPurgeAndGuards_CoverAllPaths()
    {
        var nonQueryQueue = new Queue<int>([1, 0, 1, 0, 4999, 5000, 42]);
        var scalarQueue = new Queue<object?>([1, 0]);
        var conn = new FakeDbConnection(ConnectionState.Closed)
        {
            OnExecuteNonQuery = _ => nonQueryQueue.Dequeue(),
            OnExecuteScalar = _ => scalarQueue.Dequeue()
        };
        var tx = new FakeDbTransaction(conn);
        var store = MySqlInboxStore.CreateForTesting(() => conn);
        var olderThan = new DateTimeOffset(2026, 12, 1, 0, 0, 0, TimeSpan.Zero);

        (await store.CompleteAsync("m1", "c1", new DbInboxTransactionContext(conn, tx))).Should().BeTrue();
        conn.DisposeAsyncCount.Should().Be(0);
        (await store.CompleteAsync("m1", "c1")).Should().BeFalse();
        conn.DisposeAsyncCount.Should().Be(1);
        (await store.ReleaseAsync("m2", "c2", new PlainInboxTransactionContext(conn, tx))).Should().BeTrue();
        conn.DisposeAsyncCount.Should().Be(1);
        (await store.ReleaseAsync("m2", "c2")).Should().BeFalse();
        conn.DisposeAsyncCount.Should().Be(2);
        (await store.HasBeenProcessedAsync("m3", "c3")).Should().BeTrue();
        (await store.HasBeenProcessedAsync("m3", "c3")).Should().BeFalse();
        (await store.PurgeExpiredEntriesAsync(olderThan)).Should().Be(4999);
        (await store.PurgeExpiredEntriesAsync(olderThan)).Should().Be(5042);

        conn.DisposeAsyncCount.Should().Be(6);
        conn.ExecutedCommands[0].CommandText.Should().Be(store.CompleteSql);
        conn.ExecutedCommands[0].Transaction.Should().BeSameAs(tx);
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@MessageId" && Equals(p.Value, "m1"));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@ConsumerName" && Equals(p.Value, "c1"));
        conn.ExecutedCommands[2].CommandText.Should().Be(store.ReleaseSql);
        conn.ExecutedCommands[2].Transaction.Should().BeSameAs(tx);
        conn.ExecutedCommands[2].Parameters.Should().Contain(p => p.Name == "@MessageId" && Equals(p.Value, "m2"));
        conn.ExecutedCommands[2].Parameters.Should().Contain(p => p.Name == "@ConsumerName" && Equals(p.Value, "c2"));
        conn.ExecutedCommands[4].CommandText.Should().Contain("SELECT EXISTS");
        conn.ExecutedCommands[4].Parameters.Should().Contain(p => p.Name == "@MessageId" && Equals(p.Value, "m3"));
        conn.ExecutedCommands[4].Parameters.Should().Contain(p => p.Name == "@ConsumerName" && Equals(p.Value, "c3"));
        conn.ExecutedCommands[6].CommandText.Should().Contain("DELETE FROM");
        conn.ExecutedCommands[6].Parameters.Should().Contain(p => p.Name == "@OlderThan" && Equals(p.Value, olderThan.UtcDateTime));

        using var cts = new CancellationTokenSource();
        var cancelConn = new FakeDbConnection(ConnectionState.Open)
        {
            OnExecuteNonQuery = _ =>
            {
                cts.Cancel();
                return 5000;
            }
        };
        var cancelStore = MySqlInboxStore.CreateForTesting(() => cancelConn);
        (await cancelStore.PurgeExpiredEntriesAsync(olderThan, cts.Token)).Should().Be(5000);
        cancelConn.ExecutedCommands.Should().ContainSingle();

        await Assert.ThrowsAsync<ArgumentException>(() => store.CompleteAsync(" ", "c1").AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => store.CompleteAsync("m1", "").AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => store.ReleaseAsync("", "c1").AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => store.ReleaseAsync("m1", " ").AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => store.HasBeenProcessedAsync(" ", "c1").AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => store.HasBeenProcessedAsync("m1", "").AsTask());
    }

    [Fact]
    public async Task ConstructorsOptionsAndServiceCollectionExtensions_RespectOptionsAndGuards()
    {
        var customOpts = new MySqlInboxOptions { TableName = "custom_mysql_inbox" };
        var s1 = new MySqlInboxStore(customOpts);
        s1.BuildTableDdl().Should().Contain("CREATE TABLE IF NOT EXISTS `custom_mysql_inbox`");

        var s2 = new MySqlInboxStore(Options.Create(customOpts));
        s2.BuildTableDdl().Should().Contain("CREATE TABLE IF NOT EXISTS `custom_mysql_inbox`");

        var s3 = new MySqlInboxStore(() => new MySqlConnection("Server=localhost;Database=test;"), Options.Create(customOpts));
        s3.BuildTableDdl().Should().Contain("CREATE TABLE IF NOT EXISTS `custom_mysql_inbox`");

        var sTest = MySqlInboxStore.CreateForTesting(() => new FakeDbConnection(ConnectionState.Open), customOpts);
        sTest.BuildTableDdl().Should().Contain("CREATE TABLE IF NOT EXISTS `custom_mysql_inbox`");

        Func<Task> badLease = async () => await sTest.TryClaimAsync(new InboxEntry("m", "c", DateTimeOffset.UtcNow), TimeSpan.Zero);
        var leaseEx = await badLease.Should().ThrowAsync<ArgumentOutOfRangeException>();
        leaseEx.Which.Message.Should().NotBeNullOrWhiteSpace();

        Action badIdent = () => _ = new MySqlInboxStore(new MySqlInboxOptions { TableName = "bad name" });
        var identEx = badIdent.Should().Throw<ArgumentException>();
        identEx.Which.Message.Should().NotBeNullOrWhiteSpace();

        var sc1 = new ServiceCollection();
        sc1.AddMySqlInbox();
        using var sp1 = sc1.BuildServiceProvider();
        sp1.GetRequiredService<IOptions<MySqlInboxOptions>>().Value.Should().NotBeNull();
        sp1.GetRequiredService<IInboxStore>().Should().BeSameAs(sp1.GetRequiredService<MySqlInboxStore>());

        var sc2 = new ServiceCollection();
        sc2.AddMySqlInbox("Server=localhost;Database=test;");
        using var sp2 = sc2.BuildServiceProvider();
        sp2.GetRequiredService<IInboxStore>().Should().BeOfType<MySqlInboxStore>();

        var sc3 = new ServiceCollection();
        sc3.AddMySqlInbox(_ => new MySqlConnection("Server=localhost;Database=test;"));
        using var sp3 = sc3.BuildServiceProvider();
        sp3.GetRequiredService<IOptions<MySqlInboxOptions>>().Value.Should().NotBeNull();
        sp3.GetRequiredService<IInboxStore>().Should().BeOfType<MySqlInboxStore>();

        var scCfg1 = new ServiceCollection();
        scCfg1.AddMySqlInbox(o => o.TableName = "cfg_tbl_1");
        using var spCfg1 = scCfg1.BuildServiceProvider();
        spCfg1.GetRequiredService<IOptions<MySqlInboxOptions>>().Value.TableName.Should().Be("cfg_tbl_1");

        var scCfg2 = new ServiceCollection();
        scCfg2.AddMySqlInbox("Server=localhost;", o => o.TableName = "cfg_tbl_2");
        using var spCfg2 = scCfg2.BuildServiceProvider();
        spCfg2.GetRequiredService<IOptions<MySqlInboxOptions>>().Value.TableName.Should().Be("cfg_tbl_2");

        var scCfg3 = new ServiceCollection();
        scCfg3.AddMySqlInbox(_ => new MySqlConnection(), o => o.TableName = "cfg_tbl_3");
        using var spCfg3 = scCfg3.BuildServiceProvider();
        spCfg3.GetRequiredService<IOptions<MySqlInboxOptions>>().Value.TableName.Should().Be("cfg_tbl_3");

        Action wsCs = () => new ServiceCollection().AddMySqlInbox("   ");
        wsCs.Should().Throw<ArgumentException>().WithParameterName("connectionString");
        Action nullFn = () => new ServiceCollection().AddMySqlInbox((Func<IServiceProvider, MySqlConnection>)null!);
        nullFn.Should().Throw<ArgumentNullException>().WithParameterName("connectionFactory");

        Action badDollar = () => _ = new MySqlInboxStore(new MySqlInboxOptions { TableName = "bad$tbl" });
        badDollar.Should().Throw<ArgumentException>().Which.Message.Should().Contain("Invalid SQL identifier 'bad$tbl'");

        var wsConnStore = new MySqlInboxStore(new MySqlInboxOptions { ConnectionString = "   " });
        (await Assert.ThrowsAsync<InvalidOperationException>(() => wsConnStore.CompleteAsync("m", "c").AsTask()))
            .Message.Should().Contain("No MySQL connection string");

        var nullFacStore = new MySqlInboxStore(() => null!);
        (await Assert.ThrowsAsync<InvalidOperationException>(() => nullFacStore.CompleteAsync("m", "c").AsTask()))
            .Message.Should().Contain("factory returned null");

        var mismatchTxStore = new MySqlInboxStore(new MySqlInboxOptions { ConnectionString = "Server=localhost;" });
        var halfMySqlTx = new DbInboxTransactionContext(new MySqlConnection(), new FakeDbTransaction(new FakeDbConnection()));
        (await Assert.ThrowsAsync<InvalidOperationException>(() => mismatchTxStore.CompleteAsync("m", "c", halfMySqlTx).AsTask()))
            .Message.Should().Contain("requires a MySqlConnection and MySqlTransaction");

        Action n1 = () => ((IServiceCollection)null!).AddMySqlInbox();
        Action n2 = () => ((IServiceCollection)null!).AddMySqlInbox("cs");
        Action n3 = () => ((IServiceCollection)null!).AddMySqlInbox(_ => new MySqlConnection());
        n1.Should().Throw<ArgumentNullException>();
        n2.Should().Throw<ArgumentNullException>();
        n3.Should().Throw<ArgumentNullException>();
    }
}
