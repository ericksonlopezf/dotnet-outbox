// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Inbox.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using Npgsql;
using NpgsqlTypes;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Inbox.PostgreSql.Tests;

[Trait("Category", "Unit")]
public sealed class PostgreSqlInboxStoreExecutionTests
{
    private sealed class PlainInboxTransactionContext(object? connection, object? transaction) : IInboxTransactionContext
    {
        public object? Connection { get; } = connection;
        public object? Transaction { get; } = transaction;
    }

    [Fact]
    public async Task TryClaimAsync_OutcomesFallbackStatusTenantAndCompanyResolvers_BehaveAsContracted()
    {
        var now = new DateTimeOffset(2026, 12, 18, 14, 0, 0, TimeSpan.Zero);
        var processedAt = now.AddMinutes(-2);
        var clock = new FakeTimeProvider(now);
        var lease = TimeSpan.FromMinutes(5);
        var tenantId = Guid.NewGuid();
        var companyId = Guid.NewGuid();
        var entry = new InboxEntry("msg-pg-1", "BillingConsumer", processedAt);

        // 1. Direct outcomes 0, 2, 1, 99 + tenant/company columns with valid Guids
        var scalars = new Queue<object?>([0, 2, 1, 99]);
        var conn = new FakeDbConnection(ConnectionState.Closed)
        {
            OnExecuteScalar = _ => scalars.Dequeue()
        };
        var opts = new PostgreSqlInboxOptions
        {
            EnableTenantColumn = true,
            EnableCompanyColumn = true,
            AmbientTenantIdResolver = () => tenantId,
            AmbientCompanyIdResolver = () => companyId
        };
        var store = PostgreSqlInboxStore.CreateForTesting(() => conn, opts, clock);

        (await store.TryClaimAsync(entry, lease)).Should().Be(InboxClaimResult.Claimed);
        (await store.TryClaimAsync(entry, lease)).Should().Be(InboxClaimResult.AlreadyCompleted);
        (await store.TryClaimAsync(entry, lease)).Should().Be(InboxClaimResult.AlreadyInProgress);
        (await store.TryClaimAsync(entry, lease)).Should().Be(InboxClaimResult.AlreadyInProgress);

        conn.OpenAsyncCount.Should().Be(4);
        conn.DisposeAsyncCount.Should().Be(4);
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "TenantId" && Equals(p.Value, tenantId));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "CompanyId" && Equals(p.Value, companyId));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "LockedUntil" && Equals(p.Value, now.Add(lease)));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "Now" && Equals(p.Value, now));

        // 2. Fallback to _statusLookupSql when main scalar is null or DBNull + Guid.Empty / null resolvers
        var fallbackScalars = new Queue<object?>([null, 1, DBNull.Value, 0, null, DBNull.Value]);
        var fbConn = new FakeDbConnection(ConnectionState.Open)
        {
            OnExecuteScalar = _ => fallbackScalars.Dequeue()
        };
        var emptyOpts = new PostgreSqlInboxOptions
        {
            EnableTenantColumn = true,
            EnableCompanyColumn = true,
            AmbientTenantIdResolver = () => Guid.Empty,
            AmbientCompanyIdResolver = () => null
        };
        var fbStore = PostgreSqlInboxStore.CreateForTesting(() => fbConn, emptyOpts);
        var tx = new FakeDbTransaction(fbConn);

        (await fbStore.TryClaimAsync(entry, lease, new DbInboxTransactionContext(fbConn, tx))).Should().Be(InboxClaimResult.AlreadyCompleted);
        (await fbStore.TryClaimAsync(entry, lease, new PlainInboxTransactionContext(fbConn, tx))).Should().Be(InboxClaimResult.AlreadyInProgress);
        (await fbStore.TryClaimAsync(entry, lease)).Should().Be(InboxClaimResult.AlreadyInProgress);

        fbConn.OpenAsyncCount.Should().Be(0);
        fbConn.DisposeAsyncCount.Should().Be(1);
        fbConn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "TenantId" && Equals(p.Value, DBNull.Value));
        fbConn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "CompanyId" && Equals(p.Value, DBNull.Value));
        fbConn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "Now" && Equals(p.Value, processedAt));
    }

    [Fact]
    public async Task CompleteReleaseExistsPurgeAndGuards_ExecuteExpectedSqlAndBatches()
    {
        var nonQueries = new Queue<int>([1, 0, 1, 0, 4999, 5000, 15]);
        var scalars = new Queue<object?>([true, false, null]);
        var conn = new FakeDbConnection(ConnectionState.Closed)
        {
            OnExecuteNonQuery = _ => nonQueries.Dequeue(),
            OnExecuteScalar = _ => scalars.Dequeue()
        };
        var tx = new FakeDbTransaction(conn);
        var store = PostgreSqlInboxStore.CreateForTesting(() => conn);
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
        (await store.HasBeenProcessedAsync("m3", "c3")).Should().BeFalse();
        (await store.PurgeExpiredEntriesAsync(olderThan)).Should().Be(4999);
        (await store.PurgeExpiredEntriesAsync(olderThan)).Should().Be(5015);

        conn.ExecutedCommands[0].CommandText.Should().Be(store.CompleteSql);
        conn.ExecutedCommands[0].Transaction.Should().BeSameAs(tx);
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "MessageId" && Equals(p.Value, "m1"));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "ConsumerName" && Equals(p.Value, "c1"));
        conn.ExecutedCommands[1].Transaction.Should().BeNull();
        conn.ExecutedCommands[2].CommandText.Should().Be(store.ReleaseSql);
        conn.ExecutedCommands[2].Transaction.Should().BeSameAs(tx);
        conn.ExecutedCommands[2].Parameters.Should().Contain(p => p.Name == "MessageId" && Equals(p.Value, "m2"));
        conn.ExecutedCommands[2].Parameters.Should().Contain(p => p.Name == "ConsumerName" && Equals(p.Value, "c2"));
        conn.ExecutedCommands[4].CommandText.Should().Be(store.ExistsSql);
        conn.ExecutedCommands[4].Parameters.Should().Contain(p => p.Name == "MessageId" && Equals(p.Value, "m3"));
        conn.ExecutedCommands[4].Parameters.Should().Contain(p => p.Name == "ConsumerName" && Equals(p.Value, "c3"));
        conn.ExecutedCommands[7].CommandText.Should().Be(store.PurgeSql);
        conn.ExecutedCommands[7].Parameters.Should().Contain(p => p.Name == "OlderThan" && Equals(p.Value, olderThan));

        // BuildRlsTableDdl tenant & company column variants + DataSource ctor exercises OpenDataSourceConnectionAsync
        PostgreSqlInboxStore.BuildRlsTableDdl("public", "tbl", includeTenantColumn: true, includeCompanyColumn: true)
            .Should().Contain("\"tenant_id\" UUID NULL").And.Contain("\"company_id\" UUID NULL");
        PostgreSqlInboxStore.BuildRlsTableDdl("public", "tbl", includeTenantColumn: false, includeCompanyColumn: false)
            .Should().Contain("consumer_name VARCHAR(256) NOT NULL,\n    status SMALLINT");

        var badRlsSchema = Assert.Throws<ArgumentException>(() => PostgreSqlInboxStore.BuildRlsTableDdl("bad schema", "tbl"));
        badRlsSchema.Message.Should().NotBeNullOrWhiteSpace();
        var badRlsTable = Assert.Throws<ArgumentException>(() => PostgreSqlInboxStore.BuildRlsTableDdl("public", "bad table"));
        badRlsTable.Message.Should().NotBeNullOrWhiteSpace();

        foreach (var badOpts in new[]
        {
            new PostgreSqlInboxOptions { SchemaName = "bad s" },
            new PostgreSqlInboxOptions { TableName = "bad t" },
            new PostgreSqlInboxOptions { TenantColumnName = "bad tc" },
            new PostgreSqlInboxOptions { CompanyColumnName = "bad cc" }
        })
        {
            var exOpt = Assert.Throws<ArgumentException>(() => _ = new PostgreSqlInboxStore(badOpts));
            exOpt.Message.Should().NotBeNullOrWhiteSpace();
        }

        using var ds = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Database=none;Timeout=1");
        var dsStore = new PostgreSqlInboxStore(ds, Options.Create(new PostgreSqlInboxOptions { SchemaName = "custom_pg", TableName = "custom_pg_inbox" }));
        dsStore.ClaimSql.Should().Contain("\"custom_pg\".\"custom_pg_inbox\"");
        using var dsCts = new CancellationTokenSource(50);
        Func<Task> dsCall = async () => await dsStore.HasBeenProcessedAsync("m", "c", dsCts.Token);
        var dsEx = await dsCall.Should().ThrowAsync<Exception>();
        dsEx.Which.Message.Should().NotContain("NpgsqlDataSource was not configured");
        dsEx.Which.Message.Should().NotBeNullOrWhiteSpace();

        // StatusLookup parameter verification & no-DataSource messages on Exists/Purge/TryClaim
        var luScalars = new Queue<object?>([null, 1]);
        var lookupConn = new FakeDbConnection(ConnectionState.Open)
        {
            OnExecuteScalar = _ => luScalars.Dequeue()
        };
        var lookupStore = PostgreSqlInboxStore.CreateForTesting(() => lookupConn);
        var lookupEntry = new InboxEntry("msg-lu", "ConsLu", olderThan);
        (await lookupStore.TryClaimAsync(lookupEntry, TimeSpan.FromMinutes(2))).Should().Be(InboxClaimResult.AlreadyCompleted);
        lookupConn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "MessageId" && Equals(p.Value, "msg-lu"));
        lookupConn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "ConsumerName" && Equals(p.Value, "ConsLu"));
        lookupConn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "ProcessedAt" && Equals(p.Value, olderThan));
        lookupConn.ExecutedCommands[1].CommandText.Should().Contain("SELECT status");
        lookupConn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "MessageId" && Equals(p.Value, "msg-lu"));
        lookupConn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "ConsumerName" && Equals(p.Value, "ConsLu"));

        var noDsStore = new PostgreSqlInboxStore(new PostgreSqlInboxOptions());
        (await Assert.ThrowsAsync<InvalidOperationException>(() => noDsStore.TryClaimAsync(lookupEntry, TimeSpan.FromMinutes(1)).AsTask())).Message.Should().NotBeNullOrWhiteSpace();
        (await Assert.ThrowsAsync<InvalidOperationException>(() => noDsStore.HasBeenProcessedAsync("m", "c").AsTask())).Message.Should().NotBeNullOrWhiteSpace();
        (await Assert.ThrowsAsync<InvalidOperationException>(() => noDsStore.PurgeExpiredEntriesAsync(olderThan).AsTask())).Message.Should().NotBeNullOrWhiteSpace();
        (await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => lookupStore.TryClaimAsync(lookupEntry, TimeSpan.Zero).AsTask())).Message.Should().NotBeNullOrWhiteSpace();

        using var cts = new CancellationTokenSource();
        var cancelConn = new FakeDbConnection(ConnectionState.Open)
        {
            OnExecuteNonQuery = _ =>
            {
                cts.Cancel();
                return 5000;
            }
        };
        var cancelStore = PostgreSqlInboxStore.CreateForTesting(() => cancelConn);
        (await cancelStore.PurgeExpiredEntriesAsync(olderThan, cts.Token)).Should().Be(5000);

        Action nullTestingFactory = () => _ = PostgreSqlInboxStore.CreateForTesting(null!);
        nullTestingFactory.Should().Throw<ArgumentNullException>().WithParameterName("connectionFactory");

        var nullReturningStore = PostgreSqlInboxStore.CreateForTesting(() => null!);
        Func<Task> nullConnCall = async () => await nullReturningStore.HasBeenProcessedAsync("m", "c");
        (await nullConnCall.Should().ThrowAsync<InvalidOperationException>()).Which.Message.Should().Contain("returned null");

        Func<Task> emptyCompleteMsg = async () => await store.CompleteAsync(" ", "c");
        await emptyCompleteMsg.Should().ThrowAsync<ArgumentException>();
        Func<Task> emptyCompleteCons = async () => await store.CompleteAsync("m", "");
        await emptyCompleteCons.Should().ThrowAsync<ArgumentException>();
        Func<Task> emptyReleaseMsg = async () => await store.ReleaseAsync("", "c");
        await emptyReleaseMsg.Should().ThrowAsync<ArgumentException>();
        Func<Task> emptyReleaseCons = async () => await store.ReleaseAsync("m", " ");
        await emptyReleaseCons.Should().ThrowAsync<ArgumentException>();
        Func<Task> emptyExistsMsg = async () => await store.HasBeenProcessedAsync("", "c");
        await emptyExistsMsg.Should().ThrowAsync<ArgumentException>();
        Func<Task> emptyExistsCons = async () => await store.HasBeenProcessedAsync("m", " ");
        await emptyExistsCons.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task PostgreSqlInboxDeadLetterStore_AllOperationsAndGuards_BehaveAsContracted()
    {
        var t1 = new DateTimeOffset(2026, 12, 18, 10, 0, 0, TimeSpan.Zero);
        var t2 = t1.AddMinutes(5);
        var id1 = Guid.NewGuid();
        var id2 = Guid.NewGuid();
        var companyId = Guid.NewGuid();

        var nonQueries = new Queue<int>([1, 1, 1, 0, 2, 3, 4]);
        var readers = new Queue<DbDataReader>(
        [
            new FakeDbDataReader(
            [
                [id1, companyId, "OrderCreated", "{\"a\":1}", t1, 3, t2, "boom"],
                [id2, DBNull.Value, "OrderFailed", "{}", t1, 1, t2, DBNull.Value]
            ]),
            new FakeDbDataReader([[id1, companyId, "OrderCreated", "{\"a\":1}", t1, 3, t2, "boom"]]),
            new FakeDbDataReader(Array.Empty<object?[]>()),
            // GetMetrics summary (with non-null oldest) + breakdown
            new FakeDbDataReader([[5L, t1, 2L, 1L]]),
            new FakeDbDataReader([["OrderCreated", 3L], ["OrderFailed", 2L]]),
            // GetMetrics summary (with DBNull oldest and empty breakdown)
            new FakeDbDataReader([[0L, DBNull.Value, 0L, 0L]]),
            new FakeDbDataReader(Array.Empty<object?[]>()),
            // Summary with zero rows
            new FakeDbDataReader(Array.Empty<object?[]>()),
            new FakeDbDataReader(Array.Empty<object?[]>())
        ]);

        var conn = new FakeDbConnection(ConnectionState.Closed)
        {
            OnExecuteNonQuery = _ => nonQueries.Dequeue(),
            OnExecuteReader = _ => readers.Dequeue()
        };
        var tx = new FakeDbTransaction(conn);

        var opts = new PostgreSqlInboxOptions
        {
            SchemaName = "core",
            QueueTableName = "custom_queue",
            DeadLetterTableName = "custom_dlq",
            CompanyColumnName = "corp_id",
            AmbientCompanyIdResolver = () => companyId
        };
        var dlq = PostgreSqlInboxDeadLetterStore.CreateForTesting(() => conn, opts);

        var dlqEntry = new InboxDeadLetterEntry(id1, "OrderCreated", " ", t1, 3, t2, null, Guid.Empty);
        await dlq.RecordDeadLetterAsync(dlqEntry);
        var recCmd1 = conn.ExecutedCommands[^1];
        recCmd1.CommandText.Should().Contain("INSERT INTO").And.Contain("\"core\".\"custom_dlq\"");
        recCmd1.Parameters.Should().Contain(p => p.Name == "Id" && Equals(p.Value, id1));
        recCmd1.Parameters.Should().Contain(p => p.Name == "CompanyId" && Equals(p.Value, DBNull.Value));
        recCmd1.Parameters.Should().Contain(p => p.Name == "MessageType" && Equals(p.Value, "OrderCreated"));
        recCmd1.Parameters.Should().Contain(p => p.Name == "Payload" && Equals(p.Value, "{}"));
        recCmd1.Parameters.Should().Contain(p => p.Name == "ReceivedAt" && Equals(p.Value, t1));
        recCmd1.Parameters.Should().Contain(p => p.Name == "RetryCount" && Equals(p.Value, 3));
        recCmd1.Parameters.Should().Contain(p => p.Name == "FailedAt" && Equals(p.Value, t2));
        recCmd1.Parameters.Should().Contain(p => p.Name == "Error" && Equals(p.Value, DBNull.Value));

        var ambientEntry = new InboxDeadLetterEntry(id2, "OrderFailed", "{\"x\":1}", t1, 1, t2, "err", null);
        await dlq.RecordDeadLetterAsync(ambientEntry, conn, tx);
        conn.ExecutedCommands[^1].Transaction.Should().BeSameAs(tx);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "CompanyId" && Equals(p.Value, companyId));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Payload" && Equals(p.Value, "{\"x\":1}"));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Error" && Equals(p.Value, "err"));
        recCmd1.Transaction.Should().BeNull();
        recCmd1.CommandText.Should().Contain("\"corp_id\"");

        var list = await dlq.GetDeadLettersAsync(limit: 5000, offset: -10, messageType: "  OrderCreated  ");
        list.Should().HaveCount(2);
        list[0].CompanyId.Should().Be(companyId);
        list[0].Error.Should().Be("boom");
        list[1].CompanyId.Should().BeNull();
        list[1].Error.Should().BeNull();
        conn.ExecutedCommands[^1].CommandText.Should().Contain("SELECT id").And.Contain("FROM \"core\".\"custom_dlq\"").And.Contain("\"corp_id\"");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Limit" && Equals(p.Value, 1000));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Offset" && Equals(p.Value, 0));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "MessageType" && Equals(p.Value, "OrderCreated"));

        (await dlq.GetByIdAsync(id1)).Should().NotBeNull();
        conn.ExecutedCommands[^1].CommandText.Should().Contain("WHERE id = @Id").And.Contain("\"corp_id\"");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Id" && Equals(p.Value, id1));
        (await dlq.GetByIdAsync(id2)).Should().BeNull();

        (await dlq.ReplayAsync(Guid.Empty)).Should().BeFalse();
        (await dlq.ReplayAsync(id1)).Should().BeTrue();
        conn.ExecutedCommands[^1].CommandText.Should().Contain("DELETE FROM \"core\".\"custom_dlq\"");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Id" && Equals(p.Value, id1));
        (await dlq.ReplayAsync(id2)).Should().BeFalse();

        int cmdsBeforeEmpty = conn.ExecutedCommands.Count;
        await Assert.ThrowsAsync<ArgumentNullException>(() => dlq.ReplayBatchAsync(null!).AsTask());
        (await dlq.ReplayBatchAsync(Array.Empty<Guid>())).Should().Be(0);
        (await dlq.ReplayBatchAsync(Array.Empty<Guid>(), conn, tx)).Should().Be(0);
        conn.ExecutedCommands.Should().HaveCount(cmdsBeforeEmpty);
        (await dlq.ReplayBatchAsync(new[] { id1, id2 })).Should().Be(2);
        var rbCmd = conn.ExecutedCommands[^1];
        rbCmd.CommandText.Should().Contain("WHERE id = ANY(@Ids)").And.Contain("INSERT INTO \"core\".\"custom_queue\"").And.Contain("\"corp_id\"");
        rbCmd.Parameters.Should().Contain(p => p.Name == "Ids");
        ((Guid[])rbCmd.Parameters.Single(p => p.Name == "Ids").Value!).Should().Equal(id1, id2);
        ((NpgsqlParameter)rbCmd.RawParameters.Single(p => p.ParameterName == "Ids")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Uuid);

        var openConn = new FakeDbConnection(ConnectionState.Open) { OnExecuteReader = _ => new FakeDbDataReader(Array.Empty<object?[]>()) };
        var openDlq = PostgreSqlInboxDeadLetterStore.CreateForTesting(() => openConn, opts);
        (await openDlq.GetDeadLettersAsync(messageType: null)).Should().BeEmpty();
        openConn.OpenAsyncCount.Should().Be(0);
        openConn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "MessageType" && Equals(p.Value, DBNull.Value));

        var nullFactoryDlq = PostgreSqlInboxDeadLetterStore.CreateForTesting(() => null!, opts);
        (await Assert.ThrowsAsync<InvalidOperationException>(() => nullFactoryDlq.GetDeadLettersAsync().AsTask())).Message.Should().NotBeNullOrWhiteSpace();
        Action nullCreateTesting = () => _ = PostgreSqlInboxDeadLetterStore.CreateForTesting(null!);
        nullCreateTesting.Should().Throw<ArgumentNullException>();

        (await dlq.PurgeAsync(t2, "   ")).Should().Be(3);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("DELETE FROM \"core\".\"custom_dlq\"");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "FailedBefore" && Equals(p.Value, t2));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "MessageType" && Equals(p.Value, DBNull.Value));

        (await dlq.PurgeAsync(null, "  MyMsg  ")).Should().Be(4);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "FailedBefore" && Equals(p.Value, DBNull.Value));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "MessageType" && Equals(p.Value, "MyMsg"));

        var metrics1 = await dlq.GetMetricsAsync();
        metrics1.DeadLetterCount.Should().Be(5);
        metrics1.PendingInboxCount.Should().Be(2);
        metrics1.FailedInboxCount.Should().Be(1);
        metrics1.OldestDeadLetterAt.Should().Be(t1);
        metrics1.DeadLettersByMessageType.Should().Contain(new KeyValuePair<string, long>("OrderCreated", 3));

        var metrics2 = await dlq.GetMetricsAsync();
        metrics2.OldestDeadLetterAt.Should().BeNull();
        metrics2.DeadLettersByMessageType.Should().BeEmpty();

        var metrics3 = await dlq.GetMetricsAsync();
        metrics3.DeadLetterCount.Should().Be(0);

        var dlqFallback = PostgreSqlInboxDeadLetterStore.CreateForTesting(() => conn, new PostgreSqlInboxOptions { TableName = "fallback_q", QueueTableName = " " });
        dlqFallback.BuildReplaySingleSql().Should().Contain("\"public\".\"fallback_q\"");
        PostgreSqlInboxDeadLetterStore.BuildRlsDeadLetterTableDdl("core", "inbox_dlq").Should().Contain("CREATE TABLE IF NOT EXISTS \"core\".\"inbox_dlq\"");
        Assert.Throws<ArgumentException>(() => PostgreSqlInboxDeadLetterStore.BuildRlsDeadLetterTableDdl("bad name", "inbox_dlq"));
        Assert.Throws<ArgumentException>(() => PostgreSqlInboxDeadLetterStore.BuildRlsDeadLetterTableDdl("core", "bad name"));
        Assert.Throws<ArgumentException>(() => PostgreSqlInboxDeadLetterStore.CreateForTesting(() => conn, new PostgreSqlInboxOptions { SchemaName = "bad name" }));
        Assert.Throws<ArgumentException>(() => PostgreSqlInboxDeadLetterStore.CreateForTesting(() => conn, new PostgreSqlInboxOptions { QueueTableName = "bad name" }));
        Assert.Throws<ArgumentException>(() => PostgreSqlInboxDeadLetterStore.CreateForTesting(() => conn, new PostgreSqlInboxOptions { DeadLetterTableName = "bad name" }));
        Assert.Throws<ArgumentException>(() => PostgreSqlInboxDeadLetterStore.CreateForTesting(() => conn, new PostgreSqlInboxOptions { CompanyColumnName = "bad name" }));
        Assert.Throws<ArgumentException>(() => PostgreSqlInboxDeadLetterStore.CreateForTesting(() => conn, new PostgreSqlInboxOptions { TenantColumnName = "bad name" }))
            .Message.Should().Contain("Invalid SQL identifier");

        using var ds = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Database=none;Timeout=1");
        var dsDlq = new PostgreSqlInboxDeadLetterStore(ds, Options.Create(new PostgreSqlInboxOptions { SchemaName = "app_dlq", QueueTableName = "app_q", DeadLetterTableName = "app_dlq_tbl", CompanyColumnName = "corp_id" }));
        dsDlq.BuildReplaySingleSql().Should().Contain("\"app_dlq\".\"app_dlq_tbl\"").And.Contain("\"corp_id\"");
        using var npgsqlFake = new NpgsqlConnection("Host=127.0.0.1;Database=none");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => dsDlq.RecordDeadLetterAsync(dlqEntry, conn, tx).AsTask())).Message.Should().NotBeNullOrWhiteSpace();
        (await Assert.ThrowsAsync<InvalidOperationException>(() => dsDlq.RecordDeadLetterAsync(dlqEntry, npgsqlFake, tx).AsTask())).Message.Should().NotBeNullOrWhiteSpace();
        (await Assert.ThrowsAsync<InvalidOperationException>(() => dsDlq.RecordDeadLetterAsync(dlqEntry, npgsqlFake, null).AsTask())).Message.Should().NotBeNullOrWhiteSpace();
        using var dsCts = new CancellationTokenSource(50);
        Func<Task> dsCall = async () => await dsDlq.GetMetricsAsync(dsCts.Token);
        var dsEx = await dsCall.Should().ThrowAsync<Exception>();
        dsEx.Which.Message.Should().NotContain("NpgsqlDataSource was not configured");
        dsEx.Which.Message.Should().NotBeNullOrWhiteSpace();

        var sc = new ServiceCollection();
        sc.AddSingleton(ds);
        sc.AddPostgreSqlInbox();
        using var sp = sc.BuildServiceProvider();
        sp.GetRequiredService<IOptions<PostgreSqlInboxOptions>>().Value.Should().NotBeNull();
        sp.GetRequiredService<IInboxStore>().Should().BeSameAs(sp.GetRequiredService<PostgreSqlInboxStore>());
        sp.GetRequiredService<IInboxDeadLetterStore>().Should().BeSameAs(sp.GetRequiredService<PostgreSqlInboxDeadLetterStore>());
        Action nullSc = () => ((IServiceCollection)null!).AddPostgreSqlInbox();
        nullSc.Should().Throw<ArgumentNullException>();

        var noDsDlq = new PostgreSqlInboxDeadLetterStore(opts);
        (await noDsDlq.ReplayBatchAsync(Array.Empty<Guid>())).Should().Be(0);
        (await Assert.ThrowsAsync<InvalidOperationException>(() => noDsDlq.RecordDeadLetterAsync(dlqEntry).AsTask())).Message.Should().Contain("NpgsqlDataSource");
        (await Assert.ThrowsAsync<ArgumentNullException>(() => noDsDlq.RecordDeadLetterAsync(dlqEntry, (DbConnection)null!, null).AsTask())).ParamName.Should().Be("connection");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => noDsDlq.GetDeadLettersAsync().AsTask())).Message.Should().Contain("NpgsqlDataSource");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => noDsDlq.GetByIdAsync(id1).AsTask())).Message.Should().Contain("NpgsqlDataSource");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => noDsDlq.ReplayAsync(id1).AsTask())).Message.Should().Contain("NpgsqlDataSource");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => noDsDlq.ReplayBatchAsync(new[] { id1 }).AsTask())).Message.Should().Contain("NpgsqlDataSource");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => noDsDlq.PurgeAsync().AsTask())).Message.Should().Contain("NpgsqlDataSource");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => noDsDlq.GetMetricsAsync().AsTask())).Message.Should().Contain("NpgsqlDataSource");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => noDsDlq.RecordDeadLetterAsync(dlqEntry, Substitute.For<DbConnection>(), null).AsTask())).Message.Should().Contain("NpgsqlConnection");
        await Assert.ThrowsAsync<ArgumentNullException>(() => noDsDlq.RecordDeadLetterAsync(null!).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => noDsDlq.RecordDeadLetterAsync(null!, conn, tx).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => noDsDlq.ReplayBatchAsync(null!).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => noDsDlq.ReplayBatchAsync(null!, conn, tx).AsTask());

        var scCfg = new ServiceCollection();
        scCfg.AddSingleton(ds);
        scCfg.AddPostgreSqlInbox(o => o.TableName = "pg_cfg_tbl");
        using var spCfg = scCfg.BuildServiceProvider();
        spCfg.GetRequiredService<IOptions<PostgreSqlInboxOptions>>().Value.TableName.Should().Be("pg_cfg_tbl");

        Assert.Throws<ArgumentException>(() => PostgreSqlInboxDeadLetterStore.BuildRlsDeadLetterTableDdl("bad$schema", "inbox_dlq"))
            .Message.Should().Contain("bad$schema");
        Assert.Throws<ArgumentException>(() => PostgreSqlInboxDeadLetterStore.BuildRlsDeadLetterTableDdl("core", "bad$tbl"))
            .Message.Should().Contain("bad$tbl");

        var realPgStore = new PostgreSqlInboxStore(ds, Options.Create(new PostgreSqlInboxOptions()));
        using var realNpgsqlConn = new NpgsqlConnection("Host=127.0.0.1;Database=none");
        var halfPgTx = new DbInboxTransactionContext(realNpgsqlConn, tx);
        (await Assert.ThrowsAsync<InvalidOperationException>(() => realPgStore.CompleteAsync("m", "c", halfPgTx).AsTask()))
            .Message.Should().Contain("NpgsqlConnection and NpgsqlTransaction");
    }
}
