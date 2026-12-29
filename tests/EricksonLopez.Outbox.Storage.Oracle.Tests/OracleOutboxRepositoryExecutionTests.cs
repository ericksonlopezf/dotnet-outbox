// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Linq;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Extensions.Options;
using Oracle.ManagedDataAccess.Client;
using Xunit;

namespace EricksonLopez.Outbox.Storage.Oracle.Tests;

[Trait("Category", "Unit")]
public sealed class OracleOutboxRepositoryExecutionTests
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
        return ex;
    }

    [Fact]
    public async Task OracleOutboxRepository_AllMethodsChunkingAndGuards_BehaveAsContracted()
    {
        Action nullFactory = () => _ = new OracleOutboxRepository(null!);
        nullFactory.Should().Throw<ArgumentNullException>().WithParameterName("connectionFactory");

        Action badSchema = () => _ = new OracleOutboxRepository(
            () => new FakeStorageDbConnection(),
            Options.Create(new OutboxRuntimeOptions { SchemaName = "bad-schema", TableName = "messages" }));
        badSchema.Should().Throw<ArgumentException>().WithMessage("*Schema name*");

        Action badTable = () => _ = new OracleOutboxRepository(
            () => new FakeStorageDbConnection(),
            Options.Create(new OutboxRuntimeOptions { SchemaName = "", TableName = "bad-table" }));
        badTable.Should().Throw<ArgumentException>().WithMessage("*Table name*");

        var conn = new FakeStorageDbConnection(ConnectionState.Closed);
        var otherConn = new FakeStorageDbConnection(ConnectionState.Closed);
        var tx = new FakeStorageDbTransaction(conn);
        var otherTx = new FakeStorageDbTransaction(otherConn);

        var id1 = Guid.NewGuid();
        var id2 = Guid.NewGuid();
        var dto = new DateTimeOffset(2026, 12, 18, 10, 0, 0, TimeSpan.Zero);
        var dt = dto.UtcDateTime;
        string[] msgCols =
        [
            "fencing_token", "id", "type", "payload", "correlation_id", "causation_id",
            "headers_json", "created_at", "processed_at", "deliver_at",
            "state", "error", "retry_count"
        ];

        // 902 claim IDs to hit MaxInClauseChunkSize=900 chunking + sorting (CreatedAt + Id tie-break)
        var manyIdRows = new List<object?[]>(902);
        var manyMsgRows = new List<object?[]>(902);
        var lateSortId = Guid.NewGuid();
        var earlyHiId = Guid.Parse("ffffffff-ffff-ffff-ffff-ffffffffffff");
        var earlyLoId = Guid.Parse("00000000-0000-0000-0000-000000000001");
        for (int i = 0; i < 902; i++)
        {
            var g = i == 0 ? lateSortId : i == 1 ? earlyHiId : i == 901 ? earlyLoId : Guid.NewGuid();
            var rowDt = i == 0 ? dt.AddMinutes(5) : dt;
            var corrVal = i == 901 ? (object)"c-sort" : DBNull.Value;
            var causVal = i == 901 ? (object)"k-sort" : DBNull.Value;
            var errVal = i == 901 ? (object)"e-sort" : DBNull.Value;
            manyIdRows.Add([g.ToByteArray()]);
            manyMsgRows.Add([1L, g.ToByteArray(), "t", new byte[] { 1 }, corrVal, causVal, new byte[] { 2 }, rowDt, null, null, 0, errVal, 0]);
        }

        string[] msgColsNoFence =
        [
            "id", "type", "payload", "correlation_id", "causation_id",
            "headers_json", "created_at", "processed_at", "deliver_at",
            "state", "error", "retry_count"
        ];

        // 900-chunk boundary unsorted check (must NOT re-sort when claimedIds.Count == 900)
        var exact900Ids = new List<object?[]>(900);
        for (int i = 0; i < 900; i++)
        {
            var gid = i == 0 ? earlyHiId : i == 1 ? earlyLoId : Guid.NewGuid();
            exact900Ids.Add([gid.ToByteArray()]);
        }
        var exact900Rows = new List<object?[]>
        {
            new object?[] { 1L, earlyHiId.ToByteArray(), "t", new byte[] { 1 }, DBNull.Value, DBNull.Value, new byte[] { 2 }, dt, null, null, 0, null, 0 },
            new object?[] { 1L, earlyLoId.ToByteArray(), "t", new byte[] { 1 }, DBNull.Value, DBNull.Value, new byte[] { 2 }, dt, null, null, 0, null, 0 }
        };

        var readers = new Queue<DbDataReader>(
        [
            new FakeStorageDbDataReader(Array.Empty<object?[]>(), ["id"]),
            new FakeStorageDbDataReader([[id1.ToByteArray()], [id2.ToByteArray()]], ["id"]), // for batchSize=1 test
            new FakeStorageDbDataReader([[1L, id1.ToByteArray(), "t", new byte[] { 1 }, "c", "k", new byte[] { 2 }, dto, null, null, 0, null, 0]], msgCols),
            new FakeStorageDbDataReader(manyIdRows, ["id"]),
            new FakeStorageDbDataReader(manyMsgRows.GetRange(0, 900), msgCols),
            new FakeStorageDbDataReader(manyMsgRows.GetRange(900, 2), msgCols),
            new FakeStorageDbDataReader(exact900Ids, ["id"]),
            new FakeStorageDbDataReader(exact900Rows, msgCols),
            new FakeStorageDbDataReader([[id1.ToByteArray(), "t1", DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, dto, dto, dto, 2, "err", 3]], msgColsNoFence),
            new FakeStorageDbDataReader(Array.Empty<object?[]>(), msgCols)
        ]);
        var scalars = new Queue<object?>([7L]);
        var nonQueries = new Queue<int>();
        for (int i = 0; i < 40; i++) nonQueries.Enqueue(3);

        conn.OnExecuteReader = _ => readers.Dequeue();
        conn.OnExecuteScalar = _ => scalars.Dequeue();
        conn.OnExecuteNonQuery = _ => nonQueries.Dequeue();

        var repo = OracleOutboxRepository.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { SchemaName = "APP", TableName = "OUTBOX", InstanceId = "ora-node-1", DeleteOnDispatch = false, MaxBackoffSeconds = 0, ReclaimBatchLimit = 0 }));
        var repoDelete = OracleOutboxRepository.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { SchemaName = "", TableName = "OUTBOX", InstanceId = Guid.NewGuid().ToString("D"), DeleteOnDispatch = true }));
        var repoRand1 = OracleOutboxRepository.CreateForTesting(() => conn, Options.Create(new OutboxRuntimeOptions { InstanceId = "" }));
        var repoRand1b = OracleOutboxRepository.CreateForTesting(() => conn, Options.Create(new OutboxRuntimeOptions { InstanceId = "" }));
        var repoRand2 = OracleOutboxRepository.CreateForTesting(() => conn, Options.Create(new OutboxRuntimeOptions { InstanceId = "   " }));
        var repoRand2b = OracleOutboxRepository.CreateForTesting(() => conn, Options.Create(new OutboxRuntimeOptions { InstanceId = "   " }));

        var pubRepo = new OracleOutboxRepository(() => conn);
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubRepo.MarkAsFailedAsync([CreateMsg()], "err").AsTask())).Message.Should().Contain("OracleConnection");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubRepo.InsertBatchAsync(new[] { CreateMsg() }, null!).AsTask())).Message.Should().Contain("Active database transaction");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubRepo.InsertBatchAsync(new[] { CreateMsg() }, new TestTxContext(conn, tx)).AsTask())).Message.Should().Contain("OracleConnection");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubRepo.InsertBatchAsync(new[] { CreateMsg() }, new TestTxContext(null!, tx)).AsTask())).Message.Should().Contain("OracleConnection");
        using (var oraRealConn = new OracleConnection())
        {
            (await Assert.ThrowsAsync<InvalidOperationException>(() => pubRepo.InsertBatchAsync(new[] { CreateMsg() }, new TestTxContext(oraRealConn, tx)).AsTask()))
                .Message.Should().Contain("Active OracleTransaction is required");
        }

        await Assert.ThrowsAsync<ArgumentNullException>(() => repo.InsertAsync(null!, new TestTxContext(conn, tx)).AsTask());
        (await Assert.ThrowsAsync<InvalidOperationException>(() => repo.InsertAsync(CreateMsg(), null!).AsTask())).Message.Should().Contain("Active database transaction");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => repo.InsertAsync(CreateMsg(), new TestTxContext(null!, tx)).AsTask())).Message.Should().Contain("connection is null");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => repo.InsertAsync(CreateMsg(), new TestTxContext(conn, null!)).AsTask())).Message.Should().Contain("Active database transaction");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => repo.InsertAsync(CreateMsg(), new TestTxContext(conn, otherTx)).AsTask())).Message.Should().Contain("does not belong");

        await Assert.ThrowsAsync<InvalidOperationException>(() => repo.InsertBatchAsync(new[] { CreateMsg() }, null!).AsTask());
        await Assert.ThrowsAsync<InvalidOperationException>(() => repo.InsertBatchAsync(new[] { CreateMsg() }, new TestTxContext(null!, tx)).AsTask());
        await Assert.ThrowsAsync<InvalidOperationException>(() => repo.InsertBatchAsync(new[] { CreateMsg() }, new TestTxContext(conn, null!)).AsTask());
        (await Assert.ThrowsAsync<InvalidOperationException>(() => repo.InsertBatchAsync(new[] { CreateMsg() }, new TestTxContext(conn, otherTx)).AsTask()))
            .Message.Should().Contain("does not belong");

        var mNull = CreateMsg(corr: null, caus: null, deliverAt: null);
        var mFull = CreateMsg(deliverAt: DateTimeOffset.UtcNow.AddMinutes(5));
        await repo.InsertAsync(mNull, new TestTxContext(conn, tx));
        await repo.InsertAsync(mFull, new TestTxContext(conn, tx));
        conn.ExecutedCommands[0].CommandText.Should().Contain("INSERT INTO \"APP\".\"OUTBOX\"");
        conn.ExecutedCommands[0].Transaction.Should().BeSameAs(tx);
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "Id" && ((byte[])p.Value!).SequenceEqual(mNull.Id.ToByteArray()));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "MessageType" && Equals(p.Value, mNull.MessageType));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "Payload" && ((byte[])p.Value!).SequenceEqual(mNull.Payload.ToArray()));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "CorrelationId" && Equals(p.Value, DBNull.Value));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "CausationId" && Equals(p.Value, DBNull.Value));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "HeadersJson" && ((byte[])p.Value!).SequenceEqual(mNull.Headers.ToArray()));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "CreatedAt" && Equals(p.Value, mNull.CreatedAt));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "DeliverAt" && Equals(p.Value, DBNull.Value));
        conn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "CorrelationId" && Equals(p.Value, "c"));
        conn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "CausationId" && Equals(p.Value, "k"));
        conn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "DeliverAt" && Equals(p.Value, mFull.DeliverAt!.Value));

        int beforeEmptyBatch = conn.ExecutedCommands.Count;
        await repo.InsertBatchAsync(ReadOnlyMemory<OutboxMessage>.Empty, new TestTxContext(conn, tx));
        conn.ExecutedCommands.Count.Should().Be(beforeEmptyBatch);
        int beforeBatch = conn.ExecutedCommands.Count;
        await repo.InsertBatchAsync(new[] { mNull, mFull }, new TestTxContext(conn, tx));
        (conn.ExecutedCommands.Count - beforeBatch).Should().Be(1);
        var batchCmd = conn.ExecutedCommands[beforeBatch];
        batchCmd.CommandText.Should().Contain("INSERT INTO \"APP\".\"OUTBOX\"");
        batchCmd.Parameters.Should().Contain(p => p.Name == "Id" && ((byte[][])p.Value!)[0].SequenceEqual(mNull.Id.ToByteArray()));
        batchCmd.Parameters.Should().Contain(p => p.Name == "MessageType" && ((string[])p.Value!)[0] == mNull.MessageType);
        batchCmd.Parameters.Should().Contain(p => p.Name == "Payload" && ((byte[][])p.Value!)[0].SequenceEqual(mNull.Payload.ToArray()));
        batchCmd.Parameters.Should().Contain(p => p.Name == "CorrelationId" && ((string?[])p.Value!)[0] == null && ((string?[])p.Value!)[1] == "c");
        batchCmd.Parameters.Should().Contain(p => p.Name == "CausationId" && ((string?[])p.Value!)[0] == null && ((string?[])p.Value!)[1] == "k");
        batchCmd.Parameters.Should().Contain(p => p.Name == "HeadersJson" && ((byte[][])p.Value!)[0].SequenceEqual(mNull.Headers.ToArray()));
        batchCmd.Parameters.Should().Contain(p => p.Name == "CreatedAt" && ((DateTimeOffset[])p.Value!)[0] == mNull.CreatedAt);
        batchCmd.Parameters.Should().Contain(p => p.Name == "DeliverAt" && Equals(((object[])p.Value!)[0], DBNull.Value) && Equals(((object[])p.Value!)[1], mFull.DeliverAt!.Value));

        (await repo.FetchPendingAsync(0)).Should().BeEmpty();
        int beforeEmptyFetch = conn.ExecutedCommands.Count;
        int commitsBeforeEmpty = conn.CommitCount;
        (await repo.FetchPendingAsync(10)).Should().BeEmpty();
        conn.CommitCount.Should().Be(commitsBeforeEmpty + 1);
        (conn.ExecutedCommands.Count - beforeEmptyFetch).Should().Be(1);
        conn.ExecutedCommands[beforeEmptyFetch].CommandText.Should().Contain("FOR UPDATE SKIP LOCKED");
        conn.ExecutedCommands[beforeEmptyFetch].Parameters.Should().Contain(p => p.Name == "MaxAgeSeconds");

        int beforeOneFetch = conn.ExecutedCommands.Count;
        var oneFetched = await repo.FetchPendingAsync(1);
        oneFetched.Should().ContainSingle();
        conn.ExecutedCommands[beforeOneFetch + 1].CommandText.Should().NotContain(":Id1");
        conn.ExecutedCommands[beforeOneFetch + 2].CommandText.Should().NotContain(":Id1");
        oneFetched[0].FencingToken.Should().Be(1L);
        oneFetched[0].Payload.ToArray().Should().Equal([1]);
        oneFetched[0].Headers.ToArray().Should().Equal([2]);
        oneFetched[0].CorrelationId.Should().Be("c");
        oneFetched[0].CausationId.Should().Be("k");
        oneFetched[0].Error.Should().BeNull();

        var fetched = await repo.FetchPendingAsync(902);
        fetched.Should().HaveCount(902);
        fetched[0].Id.Should().Be(earlyLoId);
        fetched[0].Error.Should().Be("e-sort");
        fetched[^2].Id.Should().Be(earlyHiId);
        fetched[^1].Id.Should().Be(lateSortId);
        conn.ExecutedCommands.Should().Contain(c =>
            c.CommandText.Contains("UPDATE \"APP\".\"OUTBOX\"") &&
            c.CommandText.Contains(":Id0, :Id1") &&
            c.Parameters.Any(p => p.Name == "OwnerId") &&
            c.Parameters.Any(p => p.Name == "Id0" && ((byte[])p.Value!).SequenceEqual(lateSortId.ToByteArray())));
        conn.ExecutedCommands.Should().Contain(c => c.CommandText.Contains("SELECT id, type") && c.CommandText.Contains("WHERE id IN (:Id0, :Id1") && c.Parameters.Any(p => p.Name == "Id1"));

        var fetched900 = await repo.FetchPendingAsync(900);
        fetched900.Select(x => x.Id).Should().Equal(earlyHiId, earlyLoId);

        await repoRand1.MarkAsDispatchedAsync([mFull]);
        var randOwner1 = ((byte[][])conn.ExecutedCommands[^1].Parameters.Single(p => p.Name == "OwnerId").Value!)[0];
        randOwner1.Length.Should().Be(16);
        await repoRand1b.MarkAsDispatchedAsync([mFull]);
        var randOwner1b = ((byte[][])conn.ExecutedCommands[^1].Parameters.Single(p => p.Name == "OwnerId").Value!)[0];
        randOwner1b.Should().NotEqual(randOwner1);
        await repoRand2.MarkAsDispatchedAsync([mFull]);
        var randOwner2 = ((byte[][])conn.ExecutedCommands[^1].Parameters.Single(p => p.Name == "OwnerId").Value!)[0];
        randOwner2.Should().NotEqual(randOwner1);
        await repoRand2b.MarkAsDispatchedAsync([mFull]);
        var randOwner2b = ((byte[][])conn.ExecutedCommands[^1].Parameters.Single(p => p.Name == "OwnerId").Value!)[0];
        randOwner2b.Should().NotEqual(randOwner2);

        var found = await repo.GetMessageAsync(id1, DateTimeOffset.UtcNow);
        found.Should().NotBeNull();
        found!.FencingToken.Should().Be(0);
        found.Payload.ToArray().Should().Equal("{}"u8.ToArray());
        found.Headers.ToArray().Should().Equal("{}"u8.ToArray());
        found.ProcessedAt.Should().Be(dto);
        found.DeliverAt.Should().Be(dto);
        found.CorrelationId.Should().BeNull();
        found.CausationId.Should().BeNull();
        found.Error.Should().Be("err");
        conn.ExecutedCommands[^1].CommandText.Should().Contain("FROM \"APP\".\"OUTBOX\"");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Id" && ((byte[])p.Value!).SequenceEqual(id1.ToByteArray()));
        (await repo.GetMessageAsync(id2)).Should().BeNull();

        int openBeforeEmpty = conn.OpenAsyncCount;
        await repo.MarkAsDispatchedAsync(Array.Empty<OutboxMessage>());
        await repo.MarkAsFailedAsync(Array.Empty<OutboxMessage>(), "e");
        (await repo.RenewLeaseAsync(Array.Empty<OutboxMessage>(), TimeSpan.FromSeconds(5))).Should().Be(0);
        await repo.ReleaseInFlightAsync(Array.Empty<OutboxMessage>());
        conn.OpenAsyncCount.Should().Be(openBeforeEmpty);

        await repo.MarkAsDispatchedAsync([mFull]);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("SET state = 2");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Id" && ((byte[][])p.Value!)[0].SequenceEqual(mFull.Id.ToByteArray()));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "OwnerId" && ((byte[][])p.Value!)[0].Length == 16);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "FencingToken" && ((long[])p.Value!)[0] == mFull.FencingToken);
        var ownerNamed = ((byte[][])conn.ExecutedCommands[^1].Parameters.Single(p => p.Name == "OwnerId").Value!)[0];
        ownerNamed.Should().Equal(SHA256.HashData(Encoding.UTF8.GetBytes("ora-node-1"))[..16]);

        await repoDelete.MarkAsDispatchedAsync([mFull]);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("DELETE FROM \"OUTBOX\"");
        var ownerDelete = ((byte[][])conn.ExecutedCommands[^1].Parameters.Single(p => p.Name == "OwnerId").Value!)[0];
        ownerDelete.Should().NotEqual(ownerNamed);

        await repo.MarkAsFailedAsync([mFull], null!, isDeadLetter: true);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("SET state = :State");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "State" && ((int[])p.Value!)[0] == 4);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Error" && ((string?[])p.Value!)[0] == null);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "MaxBackoffSeconds" && ((int[])p.Value!)[0] == 1);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Id" && ((byte[][])p.Value!)[0].SequenceEqual(mFull.Id.ToByteArray()));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "OwnerId" && ((byte[][])p.Value!)[0].SequenceEqual(ownerNamed));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "FencingToken" && ((long[])p.Value!)[0] == mFull.FencingToken);

        await repo.MarkAsFailedAsync([mFull], "retry", isDeadLetter: false);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "State" && ((int[])p.Value!)[0] == 3);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Error" && ((string?[])p.Value!)[0] == "retry");

        (await repo.RenewLeaseAsync([mFull], TimeSpan.FromSeconds(15))).Should().Be(3);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("SET updated_at = SYSTIMESTAMP");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Id" && ((byte[][])p.Value!)[0].SequenceEqual(mFull.Id.ToByteArray()));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "OwnerId" && ((byte[][])p.Value!)[0].SequenceEqual(ownerNamed));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "FencingToken" && ((long[])p.Value!)[0] == mFull.FencingToken);

        var relAt = DateTimeOffset.UtcNow.AddSeconds(10);
        await repo.ReleaseInFlightAsync([mFull], relAt);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("SET state = 0");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "DeliverAt" && Equals(((object[])p.Value!)[0], relAt));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Id" && ((byte[][])p.Value!)[0].SequenceEqual(mFull.Id.ToByteArray()));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "OwnerId" && ((byte[][])p.Value!)[0].SequenceEqual(ownerNamed));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "FencingToken" && ((long[])p.Value!)[0] == mFull.FencingToken);

        await repo.ReleaseInFlightAsync([mFull], null);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "DeliverAt" && Equals(((object[])p.Value!)[0], DBNull.Value));

        (await repo.ReclaimStaleMessagesAsync(TimeSpan.FromSeconds(-2))).Should().Be(3);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("ROWNUM <= :ReclaimLimit");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == ":StaleSeconds" && Equals(p.Value, 0));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == ":MaxRetryCount" && Equals(p.Value, 10));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == ":ReclaimLimit" && Equals(p.Value, 1));

        (await repo.GetPendingCountAsync()).Should().Be(7L);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("SELECT COUNT(*) FROM \"APP\".\"OUTBOX\"");

        (await repo.PurgeDispatchedMessagesAsync(DateTimeOffset.UtcNow, batchSize: 0)).Should().Be(0);
        var purgeDto = DateTimeOffset.UtcNow.AddDays(-1);
        (await repo.PurgeDispatchedMessagesAsync(purgeDto, batchSize: 50)).Should().Be(3);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("ROWNUM <= :BatchSize");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Cutoff" && Equals(p.Value, purgeDto));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "BatchSize" && Equals(p.Value, 50));

        await Assert.ThrowsAsync<ArgumentNullException>(() => repo.MarkAsDispatchedAsync(null!).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => repo.MarkAsFailedAsync(null!, "e").AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => repo.RenewLeaseAsync(null!, TimeSpan.FromSeconds(1)).AsTask());
        (await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => repo.RenewLeaseAsync([mFull], TimeSpan.Zero).AsTask())).Message.Should().Contain("Lease extension");
        await Assert.ThrowsAsync<ArgumentNullException>(() => repo.ReleaseInFlightAsync(null!).AsTask());

        using var realOraCmd = new OracleCommand();
        conn.OnCreateCommand = () => realOraCmd;
        await Assert.ThrowsAnyAsync<Exception>(() => repo.PurgeDispatchedMessagesAsync(purgeDto, batchSize: 5).AsTask());
        using var realBatchOraCmd = new OracleCommand();
        conn.OnCreateCommand = () => realBatchOraCmd;
        await Assert.ThrowsAnyAsync<Exception>(() => repo.InsertBatchAsync(new[] { mFull, CreateMsg() }, new TestTxContext(conn, tx)).AsTask());
        conn.OnCreateCommand = null;

        // Unique constraint ORA-00001 swallowed on InsertAsync; other ORA numbers rethrown
        var ora1 = CreateOracleException(1);
        ora1.Number.Should().Be(1);
        var ora942 = CreateOracleException(942);
        ora942.Number.Should().Be(942);
        conn.OnExecuteNonQuery = _ => throw ora1;
        await repo.InsertAsync(mFull, new TestTxContext(conn, tx));
        conn.OnExecuteNonQuery = _ => throw ora942;
        await Assert.ThrowsAsync<OracleException>(() => repo.InsertAsync(mFull, new TestTxContext(conn, tx)).AsTask());
    }

    [Fact]
    public async Task OracleDeadLetterRepository_AllMethodsAndGuards_BehaveAsContracted()
    {
        var opts = new TestOptionsMonitor(new OutboxRuntimeOptions { SchemaName = "APP", TableName = "ORDERS" });
        Action nullFactory = () => _ = new OracleDeadLetterRepository(null!, opts);
        nullFactory.Should().Throw<ArgumentNullException>();
        Action nullOpts = () => _ = new OracleDeadLetterRepository(() => new FakeStorageDbConnection(), null!);
        nullOpts.Should().Throw<ArgumentNullException>();

        var conn = new FakeStorageDbConnection(ConnectionState.Closed);
        var tx = new FakeStorageDbTransaction(conn);
        var now = new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero);
        var dlqId = Guid.NewGuid();
        var origId = Guid.NewGuid();

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader(
        [
            [dlqId.ToString("N"), origId.ToString("N"), "OrderEvt", null, null, null, null, now, now.AddMinutes(1), 4, null, null],
            [Guid.NewGuid().ToString("N"), Guid.NewGuid().ToString("N"), "OrderEvt2", "{}", "c", "k", "{}", now, now, 2, "MaxRetries", "boom"]
        ], []);

        var dlq = OracleDeadLetterRepository.CreateForTesting(() => conn, opts);
        dlq.IsFirstPartyImplementation.Should().BeTrue();
        var msg1 = new DeadLetterMessage(dlqId, origId, "OrderEvt", "{}"u8.ToArray(), null, null, "{}"u8.ToArray(), now, now, 4, null!, null);
        var msg2 = new DeadLetterMessage(Guid.NewGuid(), Guid.NewGuid(), "OrderEvt2", "{\"p\":1}"u8.ToArray(), "c1", "k1", "{\"h\":1}"u8.ToArray(), now, now, 2, "MaxRetries", "last-err");

        int dispBefore = conn.DisposeAsyncCount;
        await dlq.InsertAsync(msg1);
        conn.DisposeAsyncCount.Should().Be(dispBefore + 1);
        var insCmd1 = conn.ExecutedCommands[^1];
        insCmd1.CommandText.Should().Contain("INSERT INTO \"APP\".\"ORDERS_DEAD_LETTERS\"");
        insCmd1.Transaction.Should().BeNull();
        insCmd1.Parameters.Should().Contain(p => p.Name == "Id" && Equals(p.Value, dlqId.ToString("N")));
        insCmd1.Parameters.Should().Contain(p => p.Name == "OriginalMessageId" && Equals(p.Value, origId.ToString("N")));
        insCmd1.Parameters.Should().Contain(p => p.Name == "Type" && Equals(p.Value, "OrderEvt"));
        insCmd1.Parameters.Should().Contain(p => p.Name == "Payload" && Equals(p.Value, "{}"));
        insCmd1.Parameters.Should().Contain(p => p.Name == "CorrelationId" && Equals(p.Value, DBNull.Value));
        insCmd1.Parameters.Should().Contain(p => p.Name == "CausationId" && Equals(p.Value, DBNull.Value));
        insCmd1.Parameters.Should().Contain(p => p.Name == "HeadersJson" && Equals(p.Value, "{}"));
        insCmd1.Parameters.Should().Contain(p => p.Name == "CreatedAt" && Equals(p.Value, now));
        insCmd1.Parameters.Should().Contain(p => p.Name == "DeadLetteredAt" && Equals(p.Value, now));
        insCmd1.Parameters.Should().Contain(p => p.Name == "RetryCount" && Equals(p.Value, 4));
        insCmd1.Parameters.Should().Contain(p => p.Name == "ErrorReason" && Equals(p.Value, "Unknown"));
        insCmd1.Parameters.Should().Contain(p => p.Name == "LastError" && Equals(p.Value, DBNull.Value));

        await dlq.InsertAsync(msg2, new TestTxContext(conn, tx));
        conn.DisposeAsyncCount.Should().Be(dispBefore + 1);
        var insCmd2 = conn.ExecutedCommands[^1];
        insCmd2.Transaction.Should().BeSameAs(tx);
        insCmd2.Parameters.Should().Contain(p => p.Name == "CorrelationId" && Equals(p.Value, "c1"));
        insCmd2.Parameters.Should().Contain(p => p.Name == "CausationId" && Equals(p.Value, "k1"));
        insCmd2.Parameters.Should().Contain(p => p.Name == "ErrorReason" && Equals(p.Value, "MaxRetries"));
        insCmd2.Parameters.Should().Contain(p => p.Name == "LastError" && Equals(p.Value, "last-err"));

        var list = await dlq.GetAsync(10, now);
        list.Should().HaveCount(2);
        list[0].Reason.Should().Be("Unknown");
        list[0].CorrelationId.Should().BeNull();
        list[0].CausationId.Should().BeNull();
        list[0].LastError.Should().BeNull();
        list[1].Reason.Should().Be("MaxRetries");
        list[1].CorrelationId.Should().Be("c");
        list[1].CausationId.Should().Be("k");
        list[1].LastError.Should().Be("boom");
        conn.ExecutedCommands[^1].CommandText.Should().Contain("FROM \"APP\".\"ORDERS_DEAD_LETTERS\"");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Limit" && Equals(p.Value, 10));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "After" && Equals(p.Value, now));

        await dlq.GetAsync(5, null);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "After" && Equals(p.Value, DBNull.Value));

        await dlq.DeleteAsync(dlqId);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("DELETE FROM \"APP\".\"ORDERS_DEAD_LETTERS\" WHERE id = :Id");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Id" && Equals(p.Value, dlqId.ToString("N")));

        await dlq.PurgeAsync(now);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("DELETE FROM \"APP\".\"ORDERS_DEAD_LETTERS\" WHERE dead_lettered_at < :OlderThan");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "OlderThan" && Equals(p.Value, now));

        var pubDlq = new OracleDeadLetterRepository(() => new FakeStorageDbConnection(), opts);
        Func<Task> wrongConn = async () => await pubDlq.DeleteAsync(dlqId);
        (await wrongConn.Should().ThrowAsync<InvalidOperationException>()).Which.Message.Should().Contain("OracleConnection");
        await Assert.ThrowsAsync<NullReferenceException>(() => pubDlq.InsertAsync(msg1, new TestTxContext(conn, tx)).AsTask());

        using var dlqRealCmd = new OracleCommand();
        conn.OnCreateCommand = () => dlqRealCmd;
        await Assert.ThrowsAnyAsync<Exception>(() => dlq.DeleteAsync(dlqId).AsTask());
        conn.OnCreateCommand = null;

        var configureCmdMethod = typeof(OracleOutboxRepository).GetMethod("ConfigureCommand", System.Reflection.BindingFlags.Static | System.Reflection.BindingFlags.NonPublic)!;
        using var oraCmdNoArray = new OracleCommand();
        configureCmdMethod.Invoke(null, [oraCmdNoArray, null]);
        oraCmdNoArray.BindByName.Should().BeTrue();
        oraCmdNoArray.ArrayBindCount.Should().Be(0);

        using var oraCmdWithArray = new OracleCommand();
        configureCmdMethod.Invoke(null, [oraCmdWithArray, 7]);
        oraCmdWithArray.BindByName.Should().BeTrue();
        oraCmdWithArray.ArrayBindCount.Should().Be(7);
    }
}
