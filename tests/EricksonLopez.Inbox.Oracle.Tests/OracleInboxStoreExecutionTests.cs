// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Inbox.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Oracle.ManagedDataAccess.Client;
using Xunit;

namespace EricksonLopez.Inbox.Oracle.Tests;

[Trait("Category", "Unit")]
public sealed class OracleInboxStoreExecutionTests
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

    private static OracleException CreateOracleException(int errorNumber)
    {
        var ctor = typeof(OracleException).GetConstructor(
            BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public,
            null,
            [typeof(int), typeof(string), typeof(string), typeof(string)],
            null);

        if (ctor is not null)
        {
            return (OracleException)ctor.Invoke([errorNumber, "ORA-test", "ORA", "fake"]);
        }

        var ex = (OracleException)RuntimeHelpers.GetUninitializedObject(typeof(OracleException));
        var colCtor = typeof(OracleErrorCollection).GetConstructor(BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public, null, Type.EmptyTypes, null);
        var col = (OracleErrorCollection)colCtor!.Invoke(null);
        var errObj = (OracleError)RuntimeHelpers.GetUninitializedObject(typeof(OracleError));
        var errNumField = typeof(OracleError).GetField("m_number", BindingFlags.Instance | BindingFlags.NonPublic)
            ?? typeof(OracleError).GetField("_number", BindingFlags.Instance | BindingFlags.NonPublic);
        errNumField?.SetValue(errObj, errorNumber);
        typeof(OracleErrorCollection).GetMethod("Add", BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public)?.Invoke(col, [errObj]);
        var errorsField = typeof(OracleException).GetField("m_errors", BindingFlags.Instance | BindingFlags.NonPublic)
            ?? typeof(OracleException).GetField("_errors", BindingFlags.Instance | BindingFlags.NonPublic);
        errorsField?.SetValue(ex, col);

        var numberField = typeof(OracleException).GetField("m_number", BindingFlags.Instance | BindingFlags.NonPublic)
            ?? typeof(OracleException).GetField("_number", BindingFlags.Instance | BindingFlags.NonPublic);
        numberField?.SetValue(ex, errorNumber);

        return ex;
    }

    [Fact]
    public async Task TryClaimAsync_InsertStealLookupAndRetryLoopBranches_ReturnExpectedResults()
    {
        var now = new DateTimeOffset(2026, 12, 18, 13, 0, 0, TimeSpan.Zero);
        var processedAt = now.AddMinutes(-3);
        var timeProvider = new FixedTimeProvider(now);
        var lease = TimeSpan.FromMinutes(4);
        var entry = new InboxEntry("msg-1", "OrdersConsumer", processedAt);

        var nonQueryQueue = new Queue<int>([1]);
        var conn = new FakeDbConnection(ConnectionState.Closed)
        {
            OnExecuteNonQuery = _ => nonQueryQueue.Dequeue()
        };
        var store = OracleInboxStore.CreateForTesting(() => conn, timeProvider: timeProvider);
        (await store.TryClaimAsync(entry, lease)).Should().Be(InboxClaimResult.Claimed);
        conn.ExecutedCommands.Should().ContainSingle();
        conn.OpenAsyncCount.Should().Be(1);
        conn.DisposeAsyncCount.Should().Be(1);
        conn.ExecutedCommands[0].CommandText.Should().Contain("INSERT INTO");
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "MessageId" && Equals(p.Value, "msg-1"));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "ConsumerName" && Equals(p.Value, "OrdersConsumer"));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "ProcessedAt" && Equals(p.Value, processedAt));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "LockedUntil" && Equals(p.Value, now.Add(lease)));

        var stealConn = new FakeDbConnection(ConnectionState.Open)
        {
            OnExecuteNonQuery = _ => nonQueryQueue.Dequeue()
        };
        nonQueryQueue.Enqueue(0);
        nonQueryQueue.Enqueue(1);
        var stealTx = new FakeDbTransaction(stealConn);
        var noClockStore = OracleInboxStore.CreateForTesting(() => stealConn);
        (await noClockStore.TryClaimAsync(entry, lease, new PlainInboxTransactionContext(stealConn, stealTx))).Should().Be(InboxClaimResult.Claimed);
        stealConn.ExecutedCommands.Should().HaveCount(2);
        stealConn.ExecutedCommands[0].CommandText.Should().Contain("INSERT INTO");
        stealConn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "MessageId" && Equals(p.Value, "msg-1"));
        stealConn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "ConsumerName" && Equals(p.Value, "OrdersConsumer"));
        stealConn.ExecutedCommands[1].CommandText.Should().NotBeNullOrWhiteSpace().And.Contain("UPDATE");
        stealConn.ExecutedCommands[1].Transaction.Should().BeSameAs(stealTx);
        stealConn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "MessageId" && Equals(p.Value, "msg-1"));
        stealConn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "ConsumerName" && Equals(p.Value, "OrdersConsumer"));
        stealConn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "LockedUntil" && Equals(p.Value, processedAt.Add(lease)));
        stealConn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "ProcessedAt" && Equals(p.Value, processedAt));
        stealConn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "Now" && Equals(p.Value, processedAt));
        stealConn.DisposeAsyncCount.Should().Be(0);

        var scalarQueue = new Queue<object?>([1, 0]);
        var lookupConn = new FakeDbConnection(ConnectionState.Open)
        {
            OnExecuteNonQuery = _ => 0,
            OnExecuteScalar = _ => scalarQueue.Dequeue()
        };
        var lookupStore = OracleInboxStore.CreateForTesting(() => lookupConn);
        (await lookupStore.TryClaimAsync(entry, lease)).Should().Be(InboxClaimResult.AlreadyCompleted);
        (await lookupStore.TryClaimAsync(entry, lease)).Should().Be(InboxClaimResult.AlreadyInProgress);
        lookupConn.ExecutedCommands[2].CommandText.Should().Contain("SELECT \"STATUS\"");
        lookupConn.ExecutedCommands[2].Parameters.Should().Contain(p => p.Name == "MessageId" && Equals(p.Value, "msg-1"));
        lookupConn.ExecutedCommands[2].Parameters.Should().Contain(p => p.Name == "ConsumerName" && Equals(p.Value, "OrdersConsumer"));

        var retryQueue = new Queue<int>([0, 0, 1]);
        var retryScalars = new Queue<object?>([DBNull.Value]);
        var retryConn = new FakeDbConnection(ConnectionState.Open)
        {
            OnExecuteNonQuery = _ => retryQueue.Dequeue(),
            OnExecuteScalar = _ => retryScalars.Dequeue()
        };
        var retryStore = OracleInboxStore.CreateForTesting(() => retryConn);
        (await retryStore.TryClaimAsync(entry, lease)).Should().Be(InboxClaimResult.Claimed);

        var exhaustedConn = new FakeDbConnection(ConnectionState.Open)
        {
            OnExecuteNonQuery = _ => 0,
            OnExecuteScalar = _ => null
        };
        var exhaustedStore = OracleInboxStore.CreateForTesting(() => exhaustedConn);
        (await exhaustedStore.TryClaimAsync(entry, lease)).Should().Be(InboxClaimResult.AlreadyInProgress);
        exhaustedConn.ExecutedCommands.Should().HaveCount(6);
    }

    [Fact]
    public async Task TryClaimAsync_UniqueConstraintOracleException_FallsBackToStealAndRethrowsOtherNumbers()
    {
        var ora1 = CreateOracleException(1);
        ora1.Number.Should().Be(1);
        var oraOther = CreateOracleException(942);
        oraOther.Number.Should().Be(942);

        var now = DateTimeOffset.UtcNow;
        var entry = new InboxEntry("msg-ora", "OrdersConsumer", now);

        var calls = 0;
        var conn1 = new FakeDbConnection(ConnectionState.Open)
        {
            OnExecuteNonQuery = _ => calls++ == 0 ? throw ora1 : 1
        };
        var store1 = OracleInboxStore.CreateForTesting(() => conn1);
        (await store1.TryClaimAsync(entry, TimeSpan.FromMinutes(1))).Should().Be(InboxClaimResult.Claimed);

        var connOther = new FakeDbConnection(ConnectionState.Open)
        {
            OnExecuteNonQuery = _ => throw oraOther
        };
        var storeOther = OracleInboxStore.CreateForTesting(() => connOther);
        Func<Task> rethrowAct = async () => await storeOther.TryClaimAsync(entry, TimeSpan.FromMinutes(1));
        await rethrowAct.Should().ThrowAsync<OracleException>();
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
        var store = OracleInboxStore.CreateForTesting(() => conn);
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
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "MessageId" && Equals(p.Value, "m1"));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "ConsumerName" && Equals(p.Value, "c1"));
        conn.ExecutedCommands[2].CommandText.Should().Be(store.ReleaseSql);
        conn.ExecutedCommands[2].Transaction.Should().BeSameAs(tx);
        conn.ExecutedCommands[2].Parameters.Should().Contain(p => p.Name == "MessageId" && Equals(p.Value, "m2"));
        conn.ExecutedCommands[2].Parameters.Should().Contain(p => p.Name == "ConsumerName" && Equals(p.Value, "c2"));
        conn.ExecutedCommands[4].CommandText.Should().Contain("SELECT COUNT(1)");
        conn.ExecutedCommands[4].Parameters.Should().Contain(p => p.Name == "MessageId" && Equals(p.Value, "m3"));
        conn.ExecutedCommands[4].Parameters.Should().Contain(p => p.Name == "ConsumerName" && Equals(p.Value, "c3"));
        conn.ExecutedCommands[6].CommandText.Should().Contain("DELETE FROM");
        conn.ExecutedCommands[6].Parameters.Should().Contain(p => p.Name == "OlderThan" && Equals(p.Value, olderThan));

        using var cts = new CancellationTokenSource();
        var cancelConn = new FakeDbConnection(ConnectionState.Open)
        {
            OnExecuteNonQuery = _ =>
            {
                cts.Cancel();
                return 5000;
            }
        };
        var cancelStore = OracleInboxStore.CreateForTesting(() => cancelConn);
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
        var customOpts = new OracleInboxOptions { SchemaName = "APP", TableName = "CUSTOM_ORA_INBOX" };
        var s1 = new OracleInboxStore(customOpts);
        s1.BuildTableDdl().Should().Contain("CREATE TABLE \"APP\".\"CUSTOM_ORA_INBOX\"");

        var s2 = new OracleInboxStore(Options.Create(customOpts));
        s2.BuildTableDdl().Should().Contain("CREATE TABLE \"APP\".\"CUSTOM_ORA_INBOX\"");

        var s3 = new OracleInboxStore(() => new OracleConnection(), Options.Create(customOpts));
        s3.BuildTableDdl().Should().Contain("CREATE TABLE \"APP\".\"CUSTOM_ORA_INBOX\"");

        var sTest = OracleInboxStore.CreateForTesting(() => new FakeDbConnection(ConnectionState.Open), customOpts);
        sTest.BuildTableDdl().Should().Contain("CREATE TABLE \"APP\".\"CUSTOM_ORA_INBOX\"");

        Func<Task> badLease = async () => await sTest.TryClaimAsync(new InboxEntry("m", "c", DateTimeOffset.UtcNow), TimeSpan.Zero);
        var leaseEx = await badLease.Should().ThrowAsync<ArgumentOutOfRangeException>();
        leaseEx.Which.Message.Should().NotBeNullOrWhiteSpace();

        Action badIdent = () => _ = new OracleInboxStore(new OracleInboxOptions { TableName = "bad name" });
        var identEx = badIdent.Should().Throw<ArgumentException>();
        identEx.Which.Message.Should().NotBeNullOrWhiteSpace();

        var sc1 = new ServiceCollection();
        sc1.AddOracleInbox();
        using var sp1 = sc1.BuildServiceProvider();
        sp1.GetRequiredService<IOptions<OracleInboxOptions>>().Value.Should().NotBeNull();
        sp1.GetRequiredService<IInboxStore>().Should().BeSameAs(sp1.GetRequiredService<OracleInboxStore>());

        var sc2 = new ServiceCollection();
        sc2.AddOracleInbox("Data Source=localhost/XE;");
        using var sp2 = sc2.BuildServiceProvider();
        sp2.GetRequiredService<IInboxStore>().Should().BeOfType<OracleInboxStore>();

        var sc3 = new ServiceCollection();
        sc3.AddOracleInbox(_ => new OracleConnection());
        using var sp3 = sc3.BuildServiceProvider();
        sp3.GetRequiredService<IOptions<OracleInboxOptions>>().Value.Should().NotBeNull();
        sp3.GetRequiredService<IInboxStore>().Should().BeOfType<OracleInboxStore>();

        Action n1 = () => ((IServiceCollection)null!).AddOracleInbox();
        Action n2 = () => ((IServiceCollection)null!).AddOracleInbox("   ");
        Action n3 = () => ((IServiceCollection)null!).AddOracleInbox((Func<IServiceProvider, OracleConnection>)null!);
        n1.Should().Throw<ArgumentNullException>().WithParameterName("services");
        n2.Should().Throw<ArgumentNullException>().WithParameterName("services");
        n3.Should().Throw<ArgumentNullException>().WithParameterName("services");

        var nullConnStore = new OracleInboxStore(new OracleInboxOptions { ConnectionString = null! });
        (await Assert.ThrowsAsync<InvalidOperationException>(() => nullConnStore.CompleteAsync("m", "c").AsTask()))
            .Message.Should().Contain("No Oracle connection string");
        var emptyConnStore = new OracleInboxStore(new OracleInboxOptions { ConnectionString = string.Empty });
        (await Assert.ThrowsAsync<InvalidOperationException>(() => emptyConnStore.CompleteAsync("m", "c").AsTask()))
            .Message.Should().Contain("No Oracle connection string");

        var scCfg1 = new ServiceCollection();
        scCfg1.AddOracleInbox(o => o.TableName = "CFG_ORA_1");
        using var spCfg1 = scCfg1.BuildServiceProvider();
        spCfg1.GetRequiredService<IOptions<OracleInboxOptions>>().Value.TableName.Should().Be("CFG_ORA_1");

        var scCfg2 = new ServiceCollection();
        scCfg2.AddOracleInbox("Data Source=localhost/XE;", o => o.TableName = "CFG_ORA_2");
        using var spCfg2 = scCfg2.BuildServiceProvider();
        spCfg2.GetRequiredService<IOptions<OracleInboxOptions>>().Value.TableName.Should().Be("CFG_ORA_2");

        var scCfg3 = new ServiceCollection();
        scCfg3.AddOracleInbox(_ => new OracleConnection(), o => o.TableName = "CFG_ORA_3");
        using var spCfg3 = scCfg3.BuildServiceProvider();
        spCfg3.GetRequiredService<IOptions<OracleInboxOptions>>().Value.TableName.Should().Be("CFG_ORA_3");

        Action wsCs = () => new ServiceCollection().AddOracleInbox("   ");
        wsCs.Should().Throw<ArgumentException>().WithParameterName("connectionString");
        Action nullFn = () => new ServiceCollection().AddOracleInbox((Func<IServiceProvider, OracleConnection>)null!);
        nullFn.Should().Throw<ArgumentNullException>().WithParameterName("connectionFactory");

        Action badDollar = () => _ = new OracleInboxStore(new OracleInboxOptions { TableName = "BAD$TBL" });
        badDollar.Should().Throw<ArgumentException>().Which.Message.Should().Contain("Invalid SQL identifier 'BAD$TBL'");

        var wsConnStore = new OracleInboxStore(new OracleInboxOptions { ConnectionString = "   " });
        (await Assert.ThrowsAsync<InvalidOperationException>(() => wsConnStore.CompleteAsync("m", "c").AsTask()))
            .Message.Should().Contain("No Oracle connection string");

        var nullFacStore = new OracleInboxStore(() => null!);
        (await Assert.ThrowsAsync<InvalidOperationException>(() => nullFacStore.CompleteAsync("m", "c").AsTask()))
            .Message.Should().Contain("factory returned null");

        var mismatchTxStore = new OracleInboxStore(new OracleInboxOptions { ConnectionString = "Data Source=localhost/XE;" });
        var halfOraTx = new DbInboxTransactionContext(new OracleConnection(), new FakeDbTransaction(new FakeDbConnection()));
        (await Assert.ThrowsAsync<InvalidOperationException>(() => mismatchTxStore.CompleteAsync("m", "c", halfOraTx).AsTask()))
            .Message.Should().Contain("requires an OracleConnection and OracleTransaction");
    }
}
