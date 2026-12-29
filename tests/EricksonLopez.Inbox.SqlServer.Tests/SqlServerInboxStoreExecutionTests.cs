// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Inbox.Persistence;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Xunit;

namespace EricksonLopez.Inbox.SqlServer.Tests;

[Trait("Category", "Unit")]
public sealed class SqlServerInboxStoreExecutionTests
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
    public async Task TryClaimAsync_OutcomeValuesAndTimeProvider_ReturnExpectedResultsAndDisposeOwnedConnection()
    {
        var now = new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero);
        var processedAt = now.AddMinutes(-5);
        var timeProvider = new FixedTimeProvider(now);
        var lease = TimeSpan.FromMinutes(3);

        var outcomes = new Queue<object?>([0, 2, 1, 99]);
        var conn = new FakeDbConnection(ConnectionState.Closed)
        {
            OnExecuteScalar = _ => outcomes.Dequeue()
        };

        var store = SqlServerInboxStore.CreateForTesting(() => conn, timeProvider: timeProvider);
        var entry = new InboxEntry("msg-1", "OrdersConsumer", processedAt);

        (await store.TryClaimAsync(entry, lease)).Should().Be(InboxClaimResult.Claimed);
        (await store.TryClaimAsync(entry, lease)).Should().Be(InboxClaimResult.AlreadyCompleted);
        (await store.TryClaimAsync(entry, lease)).Should().Be(InboxClaimResult.AlreadyInProgress);
        (await store.TryClaimAsync(entry, lease)).Should().Be(InboxClaimResult.AlreadyInProgress);

        conn.OpenAsyncCount.Should().Be(4);
        conn.DisposeAsyncCount.Should().Be(4);
        conn.ExecutedCommands.Should().HaveCount(4);

        var cmd = conn.ExecutedCommands[0];
        cmd.CommandText.Should().Be(store.ClaimSql);
        cmd.Transaction.Should().BeNull();
        cmd.Parameters.Should().Contain(p => p.Name == "@MessageId" && Equals(p.Value, "msg-1"));
        cmd.Parameters.Should().Contain(p => p.Name == "@ConsumerName" && Equals(p.Value, "OrdersConsumer"));
        cmd.Parameters.Should().Contain(p => p.Name == "@ProcessedAt" && Equals(p.Value, processedAt));
        cmd.Parameters.Should().Contain(p => p.Name == "@LockedUntil" && Equals(p.Value, now.Add(lease)));
        cmd.Parameters.Should().Contain(p => p.Name == "@Now" && Equals(p.Value, now));
    }

    [Fact]
    public async Task TryClaimAsync_WithoutTimeProviderAndWithTransactions_UsesEntryProcessedAtAndLeavesConnectionOpen()
    {
        var processedAt = new DateTimeOffset(2026, 12, 18, 12, 30, 0, TimeSpan.Zero);
        var lease = TimeSpan.FromSeconds(45);
        var conn = new FakeDbConnection(ConnectionState.Open)
        {
            OnExecuteScalar = _ => 0
        };
        var tx = new FakeDbTransaction(conn);

        var store = SqlServerInboxStore.CreateForTesting(() => conn);
        var entry = new InboxEntry("msg-2", "BillingConsumer", processedAt);

        var relResult = await store.TryClaimAsync(entry, lease, new DbInboxTransactionContext(conn, tx));
        relResult.Should().Be(InboxClaimResult.Claimed);

        var plainResult = await store.TryClaimAsync(entry, lease, new PlainInboxTransactionContext(conn, tx));
        plainResult.Should().Be(InboxClaimResult.Claimed);

        // Also verifies open-connection path without tx skips OpenAsync
        var noTxResult = await store.TryClaimAsync(entry, lease);
        noTxResult.Should().Be(InboxClaimResult.Claimed);

        conn.OpenAsyncCount.Should().Be(0);
        conn.DisposeAsyncCount.Should().Be(1);
        conn.ExecutedCommands[0].Transaction.Should().BeSameAs(tx);
        conn.ExecutedCommands[1].Transaction.Should().BeSameAs(tx);
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@Now" && Equals(p.Value, processedAt));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@LockedUntil" && Equals(p.Value, processedAt.Add(lease)));

        // Incompatible or null connection/transaction throws even with plain context
        Func<Task> badPlain = async () => await store.TryClaimAsync(entry, lease, new PlainInboxTransactionContext("not-conn", tx));
        await badPlain.Should().ThrowAsync<InvalidOperationException>();

        Func<Task> nullTxPlain = async () => await store.TryClaimAsync(entry, lease, new PlainInboxTransactionContext(conn, null));
        await nullTxPlain.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task CompleteReleaseAndHasBeenProcessed_ReturnExpectedBooleansAndValidateInputs()
    {
        var nonQueryResults = new Queue<int>([1, 0, 2, 0]);
        var scalarResults = new Queue<object?>([1, 0]);
        var conn = new FakeDbConnection(ConnectionState.Closed)
        {
            OnExecuteNonQuery = _ => nonQueryResults.Dequeue(),
            OnExecuteScalar = _ => scalarResults.Dequeue()
        };
        var tx = new FakeDbTransaction(conn);
        var store = SqlServerInboxStore.CreateForTesting(() => conn);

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
        conn.DisposeAsyncCount.Should().Be(4);
        conn.ExecutedCommands[0].CommandText.Should().Be(store.CompleteSql);
        conn.ExecutedCommands[0].Transaction.Should().BeSameAs(tx);
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@MessageId" && Equals(p.Value, "m1"));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@ConsumerName" && Equals(p.Value, "c1"));
        conn.ExecutedCommands[1].Transaction.Should().BeNull();
        conn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "@MessageId" && Equals(p.Value, "m1"));
        conn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "@ConsumerName" && Equals(p.Value, "c1"));
        conn.ExecutedCommands[2].CommandText.Should().Be(store.ReleaseSql);
        conn.ExecutedCommands[2].Transaction.Should().BeSameAs(tx);
        conn.ExecutedCommands[2].Parameters.Should().Contain(p => p.Name == "@MessageId" && Equals(p.Value, "m2"));
        conn.ExecutedCommands[2].Parameters.Should().Contain(p => p.Name == "@ConsumerName" && Equals(p.Value, "c2"));
        conn.ExecutedCommands[3].Transaction.Should().BeNull();
        conn.ExecutedCommands[4].CommandText.Should().Be(store.ExistsSql);
        conn.ExecutedCommands[4].Parameters.Should().Contain(p => p.Name == "@MessageId" && Equals(p.Value, "m3"));
        conn.ExecutedCommands[4].Parameters.Should().Contain(p => p.Name == "@ConsumerName" && Equals(p.Value, "c3"));

        Func<Task> emptyCompleteMsg = async () => await store.CompleteAsync(" ", "c1");
        await emptyCompleteMsg.Should().ThrowAsync<ArgumentException>();
        Func<Task> emptyCompleteConsumer = async () => await store.CompleteAsync("m1", "");
        await emptyCompleteConsumer.Should().ThrowAsync<ArgumentException>();
        Func<Task> emptyReleaseMsg = async () => await store.ReleaseAsync("", "c1");
        await emptyReleaseMsg.Should().ThrowAsync<ArgumentException>();
        Func<Task> emptyReleaseConsumer = async () => await store.ReleaseAsync("m1", " ");
        await emptyReleaseConsumer.Should().ThrowAsync<ArgumentException>();
        Func<Task> emptyExistsMsg = async () => await store.HasBeenProcessedAsync(" ", "c1");
        await emptyExistsMsg.Should().ThrowAsync<ArgumentException>();
        Func<Task> emptyExistsConsumer = async () => await store.HasBeenProcessedAsync("m1", "");
        await emptyExistsConsumer.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task PurgeExpiredEntriesAsync_BatchesAt5000AndStopsOnCancellation()
    {
        var olderThan = new DateTimeOffset(2026, 12, 1, 0, 0, 0, TimeSpan.Zero);
        var batches = new Queue<int>([4999, 5000, 123]);
        var conn = new FakeDbConnection(ConnectionState.Closed)
        {
            OnExecuteNonQuery = _ => batches.Dequeue()
        };
        var store = SqlServerInboxStore.CreateForTesting(() => conn);

        (await store.PurgeExpiredEntriesAsync(olderThan)).Should().Be(4999);
        conn.DisposeAsyncCount.Should().Be(1);
        (await store.PurgeExpiredEntriesAsync(olderThan)).Should().Be(5123);
        conn.DisposeAsyncCount.Should().Be(2);
        conn.ExecutedCommands.Should().HaveCount(3);
        conn.ExecutedCommands[0].CommandText.Should().Be(store.PurgeSql);
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@OlderThan" && Equals(p.Value, olderThan));

        using var cts = new CancellationTokenSource();
        var cancelConn = new FakeDbConnection(ConnectionState.Open)
        {
            OnExecuteNonQuery = _ =>
            {
                cts.Cancel();
                return 5000;
            }
        };
        var cancelStore = SqlServerInboxStore.CreateForTesting(() => cancelConn);
        (await cancelStore.PurgeExpiredEntriesAsync(olderThan, cts.Token)).Should().Be(5000);
        cancelConn.ExecutedCommands.Should().HaveCount(1);
    }

    [Fact]
    public async Task ConstructorsOptionsAndServiceCollectionExtensions_RespectOptionsAndGuards()
    {
        var customOpts = new SqlServerInboxOptions { SchemaName = "app", TableName = "custom_inbox" };
        var s1 = new SqlServerInboxStore(customOpts);
        s1.ClaimSql.Should().Contain("[app].[custom_inbox]");
        s1.BuildTableDdl().Should().Contain("IF OBJECT_ID(N'[app].[custom_inbox]'");

        var s2 = new SqlServerInboxStore(Options.Create(customOpts));
        s2.ClaimSql.Should().Contain("[app].[custom_inbox]");

        var s3 = new SqlServerInboxStore(() => new SqlConnection("Server=localhost;Database=test;"), Options.Create(customOpts));
        s3.ClaimSql.Should().Contain("[app].[custom_inbox]");

        var sTest = SqlServerInboxStore.CreateForTesting(() => new FakeDbConnection(ConnectionState.Open), customOpts);
        sTest.ClaimSql.Should().Contain("[app].[custom_inbox]");

        Func<Task> badLease = async () => await sTest.TryClaimAsync(new InboxEntry("m", "c", DateTimeOffset.UtcNow), TimeSpan.Zero);
        var leaseEx = await badLease.Should().ThrowAsync<ArgumentOutOfRangeException>();
        leaseEx.Which.Message.Should().Contain("Lease duration");

        Action badIdent = () => _ = new SqlServerInboxStore(new SqlServerInboxOptions { TableName = "bad name" });
        var identEx = badIdent.Should().Throw<ArgumentException>();
        identEx.Which.Message.Should().Contain("Invalid SQL identifier");

        var sc1 = new ServiceCollection();
        sc1.AddSqlServerInbox();
        using var sp1 = sc1.BuildServiceProvider();
        sp1.GetRequiredService<IOptions<SqlServerInboxOptions>>().Value.Should().NotBeNull();
        sp1.GetRequiredService<IInboxStore>().Should().BeSameAs(sp1.GetRequiredService<SqlServerInboxStore>());

        var sc2 = new ServiceCollection();
        sc2.AddSqlServerInbox("Server=localhost;Database=test;");
        using var sp2 = sc2.BuildServiceProvider();
        sp2.GetRequiredService<IInboxStore>().Should().BeOfType<SqlServerInboxStore>();

        var sc3 = new ServiceCollection();
        sc3.AddSqlServerInbox(_ => new SqlConnection("Server=localhost;Database=test;"));
        using var sp3 = sc3.BuildServiceProvider();
        sp3.GetRequiredService<IOptions<SqlServerInboxOptions>>().Value.Should().NotBeNull();
        sp3.GetRequiredService<IInboxStore>().Should().BeOfType<SqlServerInboxStore>();

        Action n1 = () => ((IServiceCollection)null!).AddSqlServerInbox();
        Action n2 = () => ((IServiceCollection)null!).AddSqlServerInbox("");
        Action n3 = () => ((IServiceCollection)null!).AddSqlServerInbox((Func<IServiceProvider, SqlConnection>)null!);
        n1.Should().Throw<ArgumentNullException>().WithParameterName("services");
        n2.Should().Throw<ArgumentNullException>().WithParameterName("services");
        n3.Should().Throw<ArgumentNullException>().WithParameterName("services");

        var scCfg1 = new ServiceCollection();
        scCfg1.AddSqlServerInbox(o => o.TableName = "cfg_sql_1");
        using var spCfg1 = scCfg1.BuildServiceProvider();
        spCfg1.GetRequiredService<IOptions<SqlServerInboxOptions>>().Value.TableName.Should().Be("cfg_sql_1");

        var wsConnStore = new SqlServerInboxStore(new SqlServerInboxOptions { ConnectionString = "   " });
        (await Assert.ThrowsAsync<InvalidOperationException>(() => wsConnStore.CompleteAsync("m", "c").AsTask()))
            .Message.Should().Contain("No SQL Server connection string");

        var nullFacStore = new SqlServerInboxStore(() => null!);
        (await Assert.ThrowsAsync<InvalidOperationException>(() => nullFacStore.CompleteAsync("m", "c").AsTask()))
            .Message.Should().Contain("factory returned null");

        var mismatchTxStore = new SqlServerInboxStore(new SqlServerInboxOptions { ConnectionString = "Server=localhost;" });
        var halfSqlTx = new DbInboxTransactionContext(new SqlConnection(), new FakeDbTransaction(new FakeDbConnection()));
        (await Assert.ThrowsAsync<InvalidOperationException>(() => mismatchTxStore.CompleteAsync("m", "c", halfSqlTx).AsTask()))
            .Message.Should().Contain("requires a SqlConnection and SqlTransaction");
    }
}
