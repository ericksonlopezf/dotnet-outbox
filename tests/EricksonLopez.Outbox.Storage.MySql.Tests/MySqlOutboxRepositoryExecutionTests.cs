// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Extensions.Options;
using Xunit;

namespace EricksonLopez.Outbox.Storage.MySql.Tests;

[Trait("Category", "Unit")]
public sealed class MySqlOutboxRepositoryExecutionTests
{
    private sealed class TestTxContext(object connection, object transaction) : IOutboxTransactionContext
    {
        public object Connection { get; } = connection;
        public object Transaction { get; } = transaction;
    }

    private sealed class TestOptionsMonitor(OutboxRuntimeOptions value) : IOptionsMonitor<OutboxRuntimeOptions>
    {
        public OutboxRuntimeOptions CurrentValue => value;
        public OutboxRuntimeOptions Get(string? name) => value;
        public IDisposable? OnChange(Action<OutboxRuntimeOptions, string?> listener) => null;
    }

    private static OutboxMessage CreateMsg(Guid? id = null, string? corr = "c", string? caus = "k", DateTimeOffset? deliverAt = null, long fence = 3) =>
        new(
            id ?? Guid.NewGuid(),
            "order.evt",
            "{\"a\":1}"u8.ToArray(),
            corr,
            caus,
            "{\"h\":1}"u8.ToArray(),
            new DateTimeOffset(2026, 12, 18, 10, 0, 0, TimeSpan.Zero),
            null,
            deliverAt,
            OutboxMessageStatus.Pending,
            0,
            null)
        {
            FencingToken = fence
        };

    [Fact]
    public async Task RepositoryAndSetup_ValidationInsertBatchFetchAndWorkerOps_BehaveAsContracted()
    {
        Action nullFactory = () => _ = new MySqlOutboxRepository(null!);
        nullFactory.Should().Throw<ArgumentNullException>().WithParameterName("connectionFactory");

        Action badSchema = () => _ = new MySqlOutboxRepository(
            () => new FakeStorageDbConnection(),
            Options.Create(new OutboxRuntimeOptions { SchemaName = "bad-schema", TableName = "outbox_messages" }));
        badSchema.Should().Throw<ArgumentException>().WithMessage("*Schema name*");

        Action badTable = () => _ = new MySqlOutboxRepository(
            () => new FakeStorageDbConnection(),
            Options.Create(new OutboxRuntimeOptions { SchemaName = "public", TableName = "bad-table" }));
        badTable.Should().Throw<ArgumentException>().WithMessage("*Table name*");

        var conn = new FakeStorageDbConnection(ConnectionState.Closed);
        var otherConn = new FakeStorageDbConnection(ConnectionState.Closed);
        var tx = new FakeStorageDbTransaction(conn);
        var otherTx = new FakeStorageDbTransaction(otherConn);

        var id1 = Guid.NewGuid();
        var id2 = Guid.NewGuid();
        var dt = new DateTime(2026, 12, 18, 10, 0, 0, DateTimeKind.Utc);
        string[] msgCols =
        [
            "fencing_token", "id", "type", "payload", "correlation_id", "causation_id",
            "headers_json", "created_at", "processed_at", "deliver_at",
            "state", "error", "retry_count"
        ];
        string[] msgColsNoFence =
        [
            "id", "type", "payload", "correlation_id", "causation_id",
            "headers_json", "created_at", "processed_at", "deliver_at",
            "state", "error", "retry_count"
        ];

        var readers = new Queue<DbDataReader>(
        [
            // FetchPending #1 -> empty
            new FakeStorageDbDataReader(Array.Empty<object?[]>(), ["id"]),
            // FetchPending #2 -> 2 claim ids + hydrate
            new FakeStorageDbDataReader([[id1], [id2]], ["id"]),
            new FakeStorageDbDataReader(
            [
                [5L, id1, "t1", new byte[] { 1 }, "c1", "k1", new byte[] { 2 }, dt, dt, dt, 1, "err", 1],
                [DBNull.Value, id2, "t2", DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, dt, DBNull.Value, DBNull.Value, 0, DBNull.Value, 0]
            ], msgCols),
            // GetMessageAsync found + missing
            new FakeStorageDbDataReader([[id1, "t1", new byte[] { 1 }, null, null, new byte[] { 2 }, dt, null, null, 0, null, 0]], msgColsNoFence),
            new FakeStorageDbDataReader(Array.Empty<object?[]>(), msgColsNoFence)
        ]);
        var scalars = new Queue<object?>([9L]);
        var nonQueries = new Queue<int>();
        for (int i = 0; i < 40; i++) nonQueries.Enqueue(2);

        conn.OnExecuteReader = _ => readers.Dequeue();
        conn.OnExecuteScalar = _ => scalars.Dequeue();
        conn.OnExecuteNonQuery = _ => nonQueries.Dequeue();

        var repoDefault = MySqlOutboxRepository.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { SchemaName = "public", TableName = "outbox_messages", DeleteOnDispatch = false, MaxBackoffSeconds = 0, InstanceId = "mysql-node-1", ReclaimBatchLimit = 0 }));
        var repoDelete = MySqlOutboxRepository.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { SchemaName = "public", TableName = "custom_outbox", DeleteOnDispatch = true, InstanceId = null! }));

        await Assert.ThrowsAsync<ArgumentNullException>(() => repoDefault.InsertAsync(null!, new TestTxContext(conn, tx)).AsTask());
        (await Assert.ThrowsAsync<InvalidOperationException>(() => repoDefault.InsertAsync(CreateMsg(), null!).AsTask())).Message.Should().Contain("Active database transaction");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => repoDefault.InsertAsync(CreateMsg(), new TestTxContext(null!, tx)).AsTask())).Message.Should().Contain("connection is null");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => repoDefault.InsertAsync(CreateMsg(), new TestTxContext(conn, null!)).AsTask())).Message.Should().Contain("Active database transaction");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => repoDefault.InsertAsync(CreateMsg(), new TestTxContext(conn, otherTx)).AsTask())).Message.Should().Contain("does not belong");

        using var canceledCts = new CancellationTokenSource();
        await canceledCts.CancelAsync();

        var mNull = CreateMsg(corr: null, caus: null, deliverAt: null);
        var mFull = CreateMsg(deliverAt: DateTimeOffset.UtcNow.AddMinutes(5));
        await repoDefault.InsertAsync(mNull, new TestTxContext(conn, tx));
        await repoDefault.InsertAsync(mFull, new TestTxContext(conn, tx));
        conn.ExecutedCommands[0].CommandText.Should().Contain("INSERT IGNORE INTO `outbox_messages`");
        conn.ExecutedCommands[0].Transaction.Should().BeSameAs(tx);
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@Id" && Equals(p.Value, mNull.Id));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@MessageType" && Equals(p.Value, mNull.MessageType));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@Payload");
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@CorrelationId" && Equals(p.Value, DBNull.Value));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@CausationId" && Equals(p.Value, DBNull.Value));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@HeadersJson");
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@CreatedAt" && Equals(p.Value, mNull.CreatedAt.UtcDateTime));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@DeliverAt" && Equals(p.Value, DBNull.Value));
        conn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "@CorrelationId" && Equals(p.Value, "c"));
        conn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "@CausationId" && Equals(p.Value, "k"));
        conn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "@DeliverAt" && Equals(p.Value, mFull.DeliverAt!.Value.UtcDateTime));

        int beforeEmptyInsertBatch = conn.ExecutedCommands.Count;
        await repoDefault.InsertBatchAsync(ReadOnlyMemory<OutboxMessage>.Empty, new TestTxContext(conn, tx));
        conn.ExecutedCommands.Count.Should().Be(beforeEmptyInsertBatch);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => repoDefault.InsertBatchAsync(new[] { mNull }, new TestTxContext(conn, tx), canceledCts.Token).AsTask());

        var exact400 = new OutboxMessage[400];
        for (int i = 0; i < exact400.Length; i++) exact400[i] = i % 2 == 0 ? mNull : mFull;
        int before400Batch = conn.ExecutedCommands.Count;
        await repoDefault.InsertBatchAsync(exact400, new TestTxContext(conn, tx));
        (conn.ExecutedCommands.Count - before400Batch).Should().Be(1);

        var bigBatch = new OutboxMessage[402];
        for (int i = 0; i < bigBatch.Length; i++) bigBatch[i] = i % 2 == 0 ? mNull : mFull;
        int beforeBatchCmds = conn.ExecutedCommands.Count;
        await repoDefault.InsertBatchAsync(bigBatch, new TestTxContext(conn, tx));
        (conn.ExecutedCommands.Count - beforeBatchCmds).Should().Be(2);
        var bCmd1 = conn.ExecutedCommands[beforeBatchCmds];
        bCmd1.CommandText.Should().Contain("INSERT IGNORE INTO `outbox_messages` (id, type, payload, correlation_id, causation_id, headers_json, state, created_at, updated_at, deliver_at, retry_count, fencing_token) VALUES ");
        bCmd1.CommandText.Should().Contain("(@Id0,@Type0,@Payload0,@CorrId0,@CausId0,@Headers0,0,@CreatedAt0,@CreatedAt0,@DeliverAt0,0,0),(@Id1,@Type1,@Payload1,@CorrId1,@CausId1,@Headers1,0,@CreatedAt1,@CreatedAt1,@DeliverAt1,0,0)");
        bCmd1.CommandText.Should().EndWith(";");
        bCmd1.Parameters.Should().Contain(p => p.Name == "@Id0" && Equals(p.Value, mNull.Id));
        bCmd1.Parameters.Should().Contain(p => p.Name == "@Type0" && Equals(p.Value, mNull.MessageType));
        bCmd1.Parameters.Should().Contain(p => p.Name == "@Payload0" && ((byte[])p.Value!).SequenceEqual(mNull.Payload.ToArray()));
        bCmd1.Parameters.Should().Contain(p => p.Name == "@CorrId0" && Equals(p.Value, DBNull.Value));
        bCmd1.Parameters.Should().Contain(p => p.Name == "@CausId0" && Equals(p.Value, DBNull.Value));
        bCmd1.Parameters.Should().Contain(p => p.Name == "@Headers0" && ((byte[])p.Value!).SequenceEqual(mNull.Headers.ToArray()));
        bCmd1.Parameters.Should().Contain(p => p.Name == "@CreatedAt0" && Equals(p.Value, mNull.CreatedAt.UtcDateTime));
        bCmd1.Parameters.Should().Contain(p => p.Name == "@DeliverAt0" && Equals(p.Value, DBNull.Value));
        bCmd1.Parameters.Should().Contain(p => p.Name == "@CorrId1" && Equals(p.Value, "c"));
        bCmd1.Parameters.Should().Contain(p => p.Name == "@CausId1" && Equals(p.Value, "k"));
        bCmd1.Parameters.Should().Contain(p => p.Name == "@DeliverAt1" && Equals(p.Value, mFull.DeliverAt!.Value.UtcDateTime));

        var pubRepo = new MySqlOutboxRepository(() => conn);
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubRepo.InsertBatchAsync(bigBatch, new TestTxContext(conn, tx)).AsTask())).Message.Should().Contain("MySqlConnection");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubRepo.InsertBatchAsync(bigBatch, new TestTxContext(null!, tx)).AsTask())).Message.Should().Contain("MySqlConnection");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => repoDefault.InsertBatchAsync(bigBatch, null!).AsTask())).Message.Should().Contain("Active database transaction");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => repoDefault.InsertBatchAsync(bigBatch, new TestTxContext(conn, otherTx)).AsTask())).Message.Should().Contain("does not belong");

        int beforeFetch1 = conn.ExecutedCommands.Count;
        (await repoDefault.FetchPendingAsync(10)).Should().BeEmpty();
        conn.ExecutedCommands[beforeFetch1].CommandText.Should().Contain("FOR UPDATE SKIP LOCKED");
        conn.ExecutedCommands[beforeFetch1].Parameters.Should().Contain(p => p.Name == "@BatchSize" && Equals(p.Value, 10));
        conn.ExecutedCommands[beforeFetch1].Parameters.Should().Contain(p => p.Name == "@MaxAgeSeconds" && Equals(p.Value, 2592000L));

        int beforeFetch2 = conn.ExecutedCommands.Count;
        var fetched = await repoDefault.FetchPendingAsync(10);
        fetched.Should().HaveCount(2);
        fetched[0].Id.Should().Be(id1);
        fetched[0].Payload.ToArray().Should().Equal([1]);
        fetched[0].Headers.ToArray().Should().Equal([2]);
        fetched[0].CorrelationId.Should().Be("c1");
        fetched[0].CausationId.Should().Be("k1");
        fetched[0].ProcessedAt.Should().Be(dt);
        fetched[0].DeliverAt.Should().Be(dt);
        fetched[0].Error.Should().Be("err");
        fetched[0].FencingToken.Should().Be(5L);
        fetched[1].FencingToken.Should().Be(0);
        fetched[1].Payload.ToArray().Should().Equal("{}"u8.ToArray());
        fetched[1].Headers.ToArray().Should().Equal("{}"u8.ToArray());
        conn.ExecutedCommands[beforeFetch2 + 1].CommandText.Should().Contain("SET state = 1").And.Contain("WHERE id IN (@p0,@p1)");
        conn.ExecutedCommands[beforeFetch2 + 1].Parameters.Should().Contain(p => p.Name == "@p0" && Equals(p.Value, id1.ToString()));
        conn.ExecutedCommands[beforeFetch2 + 1].Parameters.Should().Contain(p => p.Name == "@OwnerId" && Equals(p.Value, "mysql-node-1"));
        conn.ExecutedCommands[beforeFetch2 + 2].CommandText.Should().Contain("ORDER BY created_at ASC").And.Contain("WHERE id IN (@p0,@p1)");
        conn.ExecutedCommands[beforeFetch2 + 2].Parameters.Should().Contain(p => p.Name == "@p0" && Equals(p.Value, id1.ToString()));
        conn.CommitCount.Should().Be(2);

        var gotMsg = await repoDefault.GetMessageAsync(id1, DateTimeOffset.UtcNow);
        gotMsg.Should().NotBeNull();
        conn.ExecutedCommands[^1].CommandText.Should().Contain("FROM `outbox_messages`").And.Contain("WHERE id = @Id");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@Id" && Equals(p.Value, id1.ToString()));
        (await repoDefault.GetMessageAsync(id2)).Should().BeNull();

        int openBeforeEmpty = conn.OpenAsyncCount;
        await repoDefault.InsertBatchAsync(ReadOnlyMemory<OutboxMessage>.Empty, null!);
        await repoDefault.MarkAsDispatchedAsync(Array.Empty<OutboxMessage>());
        await repoDefault.MarkAsFailedAsync(Array.Empty<OutboxMessage>(), "e");
        (await repoDefault.RenewLeaseAsync(Array.Empty<OutboxMessage>(), TimeSpan.FromSeconds(5))).Should().Be(0);
        await repoDefault.ReleaseInFlightAsync(Array.Empty<OutboxMessage>());
        conn.OpenAsyncCount.Should().Be(openBeforeEmpty);

        int cancelFactoryCalls = 0;
        var repoCancel = MySqlOutboxRepository.CreateForTesting(() => { cancelFactoryCalls++; return conn; });
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => repoCancel.InsertBatchAsync(new[] { mNull }, null!, canceledCts.Token).AsTask());
        cancelFactoryCalls.Should().Be(0);

        var origNonQuery = conn.OnExecuteNonQuery;
        foreach (Func<CancellationToken, Task> op in new Func<CancellationToken, Task>[]
        {
            ct => repoDefault.MarkAsDispatchedAsync(bigBatch, ct).AsTask(),
            ct => repoDefault.MarkAsFailedAsync(bigBatch, "e", false, ct).AsTask(),
            ct => repoDefault.RenewLeaseAsync(bigBatch, TimeSpan.FromSeconds(5), ct).AsTask(),
            ct => repoDefault.ReleaseInFlightAsync(bigBatch, null, ct).AsTask()
        })
        {
            using var midCts = new CancellationTokenSource();
            int execCount = 0;
            conn.OnExecuteNonQuery = _ => { execCount++; midCts.Cancel(); return 1; };
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => op(midCts.Token));
            execCount.Should().Be(1);
        }
        conn.OnExecuteNonQuery = origNonQuery;

        int beforeExact400 = conn.ExecutedCommands.Count;
        await repoDefault.MarkAsDispatchedAsync(exact400);
        await repoDefault.MarkAsFailedAsync(exact400, "e");
        await repoDefault.RenewLeaseAsync(exact400, TimeSpan.FromSeconds(10));
        await repoDefault.ReleaseInFlightAsync(exact400);
        (conn.ExecutedCommands.Count - beforeExact400).Should().Be(4);

        int beforeDisp = conn.ExecutedCommands.Count;
        await repoDefault.MarkAsDispatchedAsync(bigBatch);
        (conn.ExecutedCommands.Count - beforeDisp).Should().Be(2);
        conn.ExecutedCommands[beforeDisp].CommandText.Should().Contain("SET state = 2")
            .And.Contain("WHERE id IN (@p0,@p1")
            .And.Contain("@p399)")
            .And.EndWith(")));")
            .And.Contain("((id = @p0 AND (@f0 = 0 OR fencing_token = @f0)) OR (id = @p1 AND (@f1 = 0 OR fencing_token = @f1))");
        conn.ExecutedCommands[beforeDisp].Parameters.Should().Contain(p => p.Name == "@p0" && Equals(p.Value, mNull.Id.ToString()));
        conn.ExecutedCommands[beforeDisp].Parameters.Should().Contain(p => p.Name == "@f0" && Equals(p.Value, 3L));
        conn.ExecutedCommands[beforeDisp].Parameters.Should().Contain(p => p.Name == "@OwnerId");

        await repoDelete.MarkAsDispatchedAsync([mFull]);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("DELETE FROM `public`.`custom_outbox`");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@OwnerId" && Equals(p.Value, string.Empty));

        await repoDefault.MarkAsFailedAsync(Array.Empty<OutboxMessage>(), "e");
        await repoDefault.MarkAsFailedAsync(bigBatch, null!, isDeadLetter: true);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("SET state = @State");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@State" && Equals(p.Value, 4));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@Error" && Equals(p.Value, DBNull.Value));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@OwnerId");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@MaxBackoffSeconds" && Equals(p.Value, 1));

        await repoDefault.MarkAsFailedAsync([mFull], "retry", isDeadLetter: false);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@State" && Equals(p.Value, 3));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@Error" && Equals(p.Value, "retry"));

        (await repoDefault.RenewLeaseAsync(Array.Empty<OutboxMessage>(), TimeSpan.FromSeconds(5))).Should().Be(0);
        (await repoDefault.RenewLeaseAsync(bigBatch, TimeSpan.FromSeconds(15))).Should().Be(4);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("SET updated_at = UTC_TIMESTAMP(6)");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@OwnerId");

        await repoDefault.ReleaseInFlightAsync(Array.Empty<OutboxMessage>());
        var relDto = DateTimeOffset.UtcNow.AddMinutes(1);
        await repoDefault.ReleaseInFlightAsync(bigBatch, relDto);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("SET state = 0");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@DeliverAt" && Equals(p.Value, relDto.UtcDateTime));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@OwnerId");

        await repoDefault.ReleaseInFlightAsync([mFull], null);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@DeliverAt" && Equals(p.Value, DBNull.Value));

        await repoDefault.ReclaimStaleMessagesAsync(TimeSpan.FromSeconds(-1));
        conn.ExecutedCommands[^1].CommandText.Should().Contain("UPDATE `outbox_messages`").And.Contain("LIMIT @ReclaimLimit");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@StaleSeconds" && Equals(p.Value, 0));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@ReclaimLimit" && Equals(p.Value, 1));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@MaxRetryCount");

        (await repoDefault.GetPendingCountAsync()).Should().Be(9L);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("SELECT COUNT(*) FROM `outbox_messages`");

        (await repoDefault.PurgeDispatchedMessagesAsync(DateTimeOffset.UtcNow, batchSize: 0)).Should().Be(0);
        var purgeCutoff = DateTimeOffset.UtcNow.AddDays(-2);
        (await repoDefault.PurgeDispatchedMessagesAsync(purgeCutoff, batchSize: 50)).Should().Be(2);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("DELETE FROM `outbox_messages`");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@Cutoff" && Equals(p.Value, purgeCutoff.UtcDateTime));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@BatchSize" && Equals(p.Value, 50));

        await Assert.ThrowsAsync<ArgumentNullException>(() => repoDefault.MarkAsDispatchedAsync(null!).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => repoDefault.MarkAsFailedAsync(null!, "e").AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => repoDefault.RenewLeaseAsync(null!, TimeSpan.FromSeconds(1)).AsTask());
        (await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => repoDefault.RenewLeaseAsync([mFull], TimeSpan.Zero).AsTask())).Message.Should().Contain("Lease extension");
        await Assert.ThrowsAsync<ArgumentNullException>(() => repoDefault.ReleaseInFlightAsync(null!).AsTask());
    }

    [Fact]
    public async Task MySqlDeadLetterRepository_AllMethodsAndGuards_BehaveAsContracted()
    {
        var opts = new TestOptionsMonitor(new OutboxRuntimeOptions { SchemaName = "", TableName = "orders" });
        Action nullFactory = () => _ = new MySqlDeadLetterRepository(null!, opts);
        nullFactory.Should().Throw<ArgumentNullException>();
        Action nullOpts = () => _ = new MySqlDeadLetterRepository(() => new FakeStorageDbConnection(), null!);
        nullOpts.Should().Throw<ArgumentNullException>();

        var conn = new FakeStorageDbConnection(ConnectionState.Closed);
        var tx = new FakeStorageDbTransaction(conn);
        var now = new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero);
        var dlqId = Guid.NewGuid();
        var origId = Guid.NewGuid();

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader(
        [
            [dlqId, origId, "OrderEvt", new byte[] { 1 }, null, null, null, now, now.AddMinutes(1), 4, null, null],
            [Guid.NewGuid(), Guid.NewGuid(), "OrderEvt2", null, "c", "k", new byte[] { 2 }, now, now, 2, "MaxRetries", "boom"]
        ], []);

        var dlq = MySqlDeadLetterRepository.CreateForTesting(() => conn, opts);
        dlq.IsFirstPartyImplementation.Should().BeTrue();
        var msg1 = new DeadLetterMessage(dlqId, origId, "OrderEvt", "{}"u8.ToArray(), null, null, "{}"u8.ToArray(), now, now, 4, null!, null);
        var msg2 = new DeadLetterMessage(Guid.NewGuid(), Guid.NewGuid(), "OrderEvt2", "{\"p\":1}"u8.ToArray(), "c1", "k1", "{\"h\":1}"u8.ToArray(), now, now, 2, "MaxRetries", "last-err");

        int dispBefore = conn.DisposeAsyncCount;
        await dlq.InsertAsync(msg1);
        conn.DisposeAsyncCount.Should().Be(dispBefore + 1);
        var insCmd1 = conn.ExecutedCommands[^1];
        insCmd1.CommandText.Should().Contain("INSERT IGNORE INTO `orders_dead_letters`");
        insCmd1.Transaction.Should().BeNull();
        insCmd1.Parameters.Should().Contain(p => p.Name == "@Id" && Equals(p.Value, dlqId));
        insCmd1.Parameters.Should().Contain(p => p.Name == "@OriginalMessageId" && Equals(p.Value, origId));
        insCmd1.Parameters.Should().Contain(p => p.Name == "@Type" && Equals(p.Value, "OrderEvt"));
        insCmd1.Parameters.Should().Contain(p => p.Name == "@Payload" && Equals(p.Value, "{}"));
        insCmd1.Parameters.Should().Contain(p => p.Name == "@CorrelationId" && Equals(p.Value, DBNull.Value));
        insCmd1.Parameters.Should().Contain(p => p.Name == "@CausationId" && Equals(p.Value, DBNull.Value));
        insCmd1.Parameters.Should().Contain(p => p.Name == "@HeadersJson" && Equals(p.Value, "{}"));
        insCmd1.Parameters.Should().Contain(p => p.Name == "@CreatedAt" && Equals(p.Value, now.UtcDateTime));
        insCmd1.Parameters.Should().Contain(p => p.Name == "@DeadLetteredAt" && Equals(p.Value, now.UtcDateTime));
        insCmd1.Parameters.Should().Contain(p => p.Name == "@RetryCount" && Equals(p.Value, 4));
        insCmd1.Parameters.Should().Contain(p => p.Name == "@ErrorReason" && Equals(p.Value, "Unknown"));
        insCmd1.Parameters.Should().Contain(p => p.Name == "@LastError" && Equals(p.Value, DBNull.Value));

        await dlq.InsertAsync(msg2, new TestTxContext(conn, tx));
        conn.DisposeAsyncCount.Should().Be(dispBefore + 1);
        var insCmd2 = conn.ExecutedCommands[^1];
        insCmd2.Transaction.Should().BeSameAs(tx);
        insCmd2.Parameters.Should().Contain(p => p.Name == "@CorrelationId" && Equals(p.Value, "c1"));
        insCmd2.Parameters.Should().Contain(p => p.Name == "@CausationId" && Equals(p.Value, "k1"));
        insCmd2.Parameters.Should().Contain(p => p.Name == "@ErrorReason" && Equals(p.Value, "MaxRetries"));
        insCmd2.Parameters.Should().Contain(p => p.Name == "@LastError" && Equals(p.Value, "last-err"));

        var list = await dlq.GetAsync(10, now);
        list.Should().HaveCount(2);
        list[0].Reason.Should().Be("Unknown");
        list[0].Payload.ToArray().Should().Equal([1]);
        list[0].CorrelationId.Should().BeNull();
        list[0].CausationId.Should().BeNull();
        list[0].Headers.ToArray().Should().Equal("{}"u8.ToArray());
        list[0].LastError.Should().BeNull();
        list[1].Reason.Should().Be("MaxRetries");
        list[1].Payload.ToArray().Should().Equal("{}"u8.ToArray());
        list[1].CorrelationId.Should().Be("c");
        list[1].CausationId.Should().Be("k");
        list[1].Headers.ToArray().Should().Equal([2]);
        list[1].LastError.Should().Be("boom");
        conn.ExecutedCommands[^1].CommandText.Should().Contain("FROM `orders_dead_letters`").And.Contain("LIMIT @Limit");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@Limit" && Equals(p.Value, 10));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@After" && Equals(p.Value, now.UtcDateTime));

        await dlq.GetAsync(5, null);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@After" && Equals(p.Value, DBNull.Value));

        await dlq.DeleteAsync(dlqId);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("DELETE FROM `orders_dead_letters` WHERE id = @Id");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@Id" && Equals(p.Value, dlqId));

        await dlq.PurgeAsync(now);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("DELETE FROM `orders_dead_letters` WHERE dead_lettered_at < @OlderThan");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@OlderThan" && Equals(p.Value, now.UtcDateTime));

        var schemaDlq = MySqlDeadLetterRepository.CreateForTesting(() => conn, new TestOptionsMonitor(new OutboxRuntimeOptions { SchemaName = "billing", TableName = "orders" }));
        await schemaDlq.DeleteAsync(dlqId);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("DELETE FROM `billing`.`orders_dead_letters`");

        var pubDlq = new MySqlDeadLetterRepository(() => new FakeStorageDbConnection(), opts);
        Func<Task> wrongConn = async () => await pubDlq.DeleteAsync(dlqId);
        await wrongConn.Should().ThrowAsync<InvalidOperationException>();
        await Assert.ThrowsAsync<NullReferenceException>(() => pubDlq.InsertAsync(msg1, new TestTxContext(conn, tx)).AsTask());
    }
}
