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
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;
using Xunit;

namespace EricksonLopez.Outbox.Storage.SqlServer.Tests;

[Trait("Category", "Unit")]
public sealed class SqlServerOutboxRepositoryExecutionTests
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

    private static OutboxMessage CreateMsg(
        Guid? id = null,
        DateTimeOffset? createdAt = null,
        string? corr = "corr",
        string? caus = "caus",
        DateTimeOffset? deliverAt = null,
        long fence = 7) =>
        new(
            id ?? Guid.NewGuid(),
            "order.created",
            "{\"ok\":true}"u8.ToArray(),
            corr,
            caus,
            "{\"h\":1}"u8.ToArray(),
            createdAt ?? new DateTimeOffset(2026, 12, 18, 10, 0, 0, TimeSpan.Zero),
            null,
            deliverAt,
            OutboxMessageStatus.Pending,
            1,
            null)
        {
            FencingToken = fence
        };

    [Fact]
    public async Task Constructors_ValidationAndInstanceIdDerivation_BehaveAsContracted()
    {
        Action nullFactory = () => _ = new SqlServerOutboxRepository(null!);
        nullFactory.Should().Throw<ArgumentNullException>().WithParameterName("connectionFactory");

        Action badSchema = () => _ = new SqlServerOutboxRepository(
            () => new FakeStorageDbConnection(),
            Options.Create(new OutboxRuntimeOptions { SchemaName = "bad-schema", TableName = "messages" }));
        badSchema.Should().Throw<ArgumentException>().WithParameterName("options").WithMessage("*Schema name*");

        Action badTable = () => _ = new SqlServerOutboxRepository(
            () => new FakeStorageDbConnection(),
            Options.Create(new OutboxRuntimeOptions { SchemaName = "dbo", TableName = "bad;table" }));
        badTable.Should().Throw<ArgumentException>().WithParameterName("options").WithMessage("*Table name*");

        var publicConn = new FakeStorageDbConnection();
        var publicRepo = new SqlServerOutboxRepository(() => publicConn);
        Action wrongConn = () => publicRepo.GetPendingCountAsync().AsTask().GetAwaiter().GetResult();
        wrongConn.Should().Throw<InvalidOperationException>().WithMessage("*SqlConnection*");

        // InstanceId parsing: empty vs Guid vs arbitrary string -> verify deterministic @OwnerId on commands
        var fixedGuid = Guid.Parse("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
        var rEmpty1 = SqlServerOutboxRepository.CreateForTesting(() => publicConn, Options.Create(new OutboxRuntimeOptions { InstanceId = "" }));
        var rEmpty2 = SqlServerOutboxRepository.CreateForTesting(() => publicConn, Options.Create(new OutboxRuntimeOptions { InstanceId = "" }));
        var rGuid = SqlServerOutboxRepository.CreateForTesting(() => publicConn, Options.Create(new OutboxRuntimeOptions { InstanceId = fixedGuid.ToString("D") }));
        var rNamed1 = SqlServerOutboxRepository.CreateForTesting(() => publicConn, Options.Create(new OutboxRuntimeOptions { InstanceId = "worker-node-alpha" }));
        var rNamed2 = SqlServerOutboxRepository.CreateForTesting(() => publicConn, Options.Create(new OutboxRuntimeOptions { InstanceId = "worker-node-alpha" }));

        var c1 = new FakeStorageDbConnection(ConnectionState.Open) { OnExecuteNonQuery = _ => 1 };
        var c2 = new FakeStorageDbConnection(ConnectionState.Open) { OnExecuteNonQuery = _ => 1 };
        await SqlServerOutboxRepository.CreateForTesting(() => c1, Options.Create(new OutboxRuntimeOptions { InstanceId = fixedGuid.ToString("D") })).MarkAsDispatchedAsync([CreateMsg()]);
        await SqlServerOutboxRepository.CreateForTesting(() => c2, Options.Create(new OutboxRuntimeOptions { InstanceId = "worker-node-alpha" })).MarkAsDispatchedAsync([CreateMsg()]);
        var c3 = new FakeStorageDbConnection(ConnectionState.Open) { OnExecuteNonQuery = _ => 1 };
        await SqlServerOutboxRepository.CreateForTesting(() => c3, Options.Create(new OutboxRuntimeOptions { InstanceId = "worker-node-alpha" })).MarkAsDispatchedAsync([CreateMsg()]);
        var c4 = new FakeStorageDbConnection(ConnectionState.Open) { OnExecuteNonQuery = _ => 1 };
        await SqlServerOutboxRepository.CreateForTesting(() => c4, Options.Create(new OutboxRuntimeOptions { InstanceId = "" })).MarkAsDispatchedAsync([CreateMsg()]);
        var c5 = new FakeStorageDbConnection(ConnectionState.Open) { OnExecuteNonQuery = _ => 1 };
        await SqlServerOutboxRepository.CreateForTesting(() => c5, Options.Create(new OutboxRuntimeOptions { InstanceId = "" })).MarkAsDispatchedAsync([CreateMsg()]);

        c1.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@OwnerId" && Equals(p.Value, fixedGuid));
        var alphaOwner1 = c2.ExecutedCommands[0].Parameters.Single(p => p.Name == "@OwnerId").Value;
        var alphaOwner2 = c3.ExecutedCommands[0].Parameters.Single(p => p.Name == "@OwnerId").Value;
        alphaOwner1.Should().Be(alphaOwner2).And.NotBe(fixedGuid);
        var randOwner1 = c4.ExecutedCommands[0].Parameters.Single(p => p.Name == "@OwnerId").Value;
        var randOwner2 = c5.ExecutedCommands[0].Parameters.Single(p => p.Name == "@OwnerId").Value;
        randOwner1.Should().NotBe(alphaOwner1).And.NotBe(randOwner2);
        _ = (rEmpty1, rEmpty2, rGuid, rNamed1, rNamed2);
    }

    [Fact]
    public async Task InsertAndInsertBatch_ValidateTransactionsExecuteSqlAndDriveDataReader()
    {
        var conn = new FakeStorageDbConnection(ConnectionState.Open);
        var otherConn = new FakeStorageDbConnection(ConnectionState.Open);
        var tx = new FakeStorageDbTransaction(conn);
        var otherTx = new FakeStorageDbTransaction(otherConn);

        var capturedRows = new List<object?[]>();
        var repo = SqlServerOutboxRepository.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { SchemaName = "app", TableName = "outbox" }),
            (_, _, reader, _) =>
            {
                while (reader.Read())
                {
                    capturedRows.Add([
                        reader.GetGuid(0),
                        reader.GetString(1),
                        reader.GetValue(2),
                        reader.IsDBNull(3) ? null : reader.GetString(3),
                        reader.IsDBNull(4) ? null : reader.GetString(4),
                        reader.GetValue(5),
                        reader.GetValue(6),
                        reader.GetValue(7),
                        reader.GetValue(8),
                        reader.IsDBNull(9) ? null : reader.GetValue(9),
                        reader.GetInt64(10)
                    ]);
                    reader.FieldCount.Should().Be(11);
                    string[] expectedNames = ["id", "type", "payload", "correlation_id", "causation_id", "headers_json", "state", "created_at", "updated_at", "deliver_at", "fencing_token"];
                    for (int colIdx = 0; colIdx < expectedNames.Length; colIdx++)
                    {
                        reader.GetName(colIdx).Should().Be(expectedNames[colIdx]);
                        reader.GetOrdinal(expectedNames[colIdx]).Should().Be(colIdx);
                        _ = reader.GetValue(colIdx);
                    }
                    reader.GetOrdinal("unknown").Should().Be(-1);
                    reader["id"].Should().Be(reader.GetValue(0));
                    reader.Depth.Should().Be(0);
                    reader.IsClosed.Should().BeFalse();
                    reader.RecordsAffected.Should().Be(-1);
                    reader.GetSchemaTable().Should().BeNull();
                    reader.NextResult().Should().BeFalse();
                    reader.GetFieldType(0).Should().Be<object>();
                    reader.GetDataTypeName(0).Should().BeEmpty();
                    reader.GetBytes(0, 0, null, 0, 0).Should().Be(0);
                    reader.GetChars(0, 0, null, 0, 0).Should().Be(0);
                    reader.GetValues([]).Should().Be(0);
                    Action badVal = () => _ = reader.GetValue(99);
                    badVal.Should().Throw<ArgumentOutOfRangeException>();
                    Action badName = () => _ = reader.GetName(99);
                    badName.Should().Throw<ArgumentOutOfRangeException>();
                    Action badData = () => _ = reader.GetData(0);
                    badData.Should().Throw<NotSupportedException>();
                }
                return Task.CompletedTask;
            });

        await Assert.ThrowsAsync<ArgumentNullException>(() => repo.InsertAsync(null!, new TestTxContext(conn, tx)).AsTask());
        (await Assert.ThrowsAsync<InvalidOperationException>(() => repo.InsertAsync(CreateMsg(), null!).AsTask())).Message.Should().Contain("Active database transaction");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => repo.InsertAsync(CreateMsg(), new TestTxContext(null!, tx)).AsTask())).Message.Should().Contain("SqlConnection");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => repo.InsertAsync(CreateMsg(), new TestTxContext(conn, null!)).AsTask())).Message.Should().Contain("Active SqlTransaction");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => repo.InsertAsync(CreateMsg(), new TestTxContext(conn, otherTx)).AsTask())).Message.Should().Contain("does not belong");

        var pubRepo = new SqlServerOutboxRepository(() => conn);
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubRepo.InsertAsync(CreateMsg(), new TestTxContext(conn, tx)).AsTask())).Message.Should().Contain("SqlConnection");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubRepo.InsertBatchAsync(new[] { CreateMsg() }, new TestTxContext(conn, tx)).AsTask())).Message.Should().Contain("SqlConnection");

        var mNulls = CreateMsg(corr: null, caus: null, deliverAt: null);
        var mFull = CreateMsg(deliverAt: DateTimeOffset.UtcNow.AddMinutes(5));
        await repo.InsertAsync(mNulls, new TestTxContext(conn, tx));
        await repo.InsertAsync(mFull, new TestTxContext(conn, tx));
        conn.ExecutedCommands.Should().HaveCount(2);
        conn.ExecutedCommands[0].CommandText.Should().Contain("INSERT INTO [app].[outbox]");
        conn.ExecutedCommands[0].Transaction.Should().BeSameAs(tx);
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@Id" && Equals(p.Value, mNulls.Id));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@MessageType" && Equals(p.Value, mNulls.MessageType));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@Payload");
        conn.ExecutedCommands[0].RawParameters!.OfType<Microsoft.Data.SqlClient.SqlParameter>().Single(p => p.ParameterName == "@Payload").Size.Should().Be(-1);
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@CorrelationId" && Equals(p.Value, DBNull.Value));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@CausationId" && Equals(p.Value, DBNull.Value));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@HeadersJson");
        conn.ExecutedCommands[0].RawParameters!.OfType<Microsoft.Data.SqlClient.SqlParameter>().Single(p => p.ParameterName == "@HeadersJson").Size.Should().Be(-1);
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@CreatedAt" && Equals(p.Value, mNulls.CreatedAt));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@DeliverAt" && Equals(p.Value, DBNull.Value));
        conn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "@CorrelationId" && Equals(p.Value, "corr"));
        conn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "@CausationId" && Equals(p.Value, "caus"));
        conn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "@DeliverAt" && Equals(p.Value, mFull.DeliverAt));

        await repo.InsertBatchAsync(ReadOnlyMemory<OutboxMessage>.Empty, new TestTxContext(conn, tx));
        capturedRows.Should().BeEmpty();

        await repo.InsertBatchAsync(new[] { mNulls, mFull }, new TestTxContext(conn, tx));
        capturedRows.Should().HaveCount(2);
        capturedRows[0][3].Should().BeNull();
        capturedRows[0][4].Should().BeNull();
        capturedRows[0][9].Should().BeNull();
        capturedRows[1][3].Should().Be("corr");
        capturedRows[1][4].Should().Be("caus");
        capturedRows[1][9].Should().Be(mFull.DeliverAt);
        capturedRows[1][10].Should().Be(7L);
    }

    [Fact]
    public async Task FetchPendingGetMessageAndCounts_ReadSortAndClampOptionsCorrectly()
    {
        var tLate = new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero);
        var tEarly = tLate.AddMinutes(-10);
        var idB = Guid.Parse("ffffffff-ffff-ffff-ffff-ffffffffffff");
        var idA = Guid.Parse("00000000-0000-0000-0000-000000000001");
        var idC = Guid.NewGuid();

        string[] cols =
        [
            "Id", "MessageType", "Payload", "CorrelationId", "CausationId",
            "HeadersJson", "CreatedAt", "ProcessedAt", "DeliverAt", "State",
            "Error", "RetryCount", "fencing_token"
        ];
        string[] colsNoFence =
        [
            "Id", "MessageType", "Payload", "CorrelationId", "CausationId",
            "HeadersJson", "CreatedAt", "ProcessedAt", "DeliverAt", "State",
            "Error", "RetryCount"
        ];

        string[] colsFenceFirst =
        [
            "fencing_token", "Id", "MessageType", "Payload", "CorrelationId", "CausationId",
            "HeadersJson", "CreatedAt", "ProcessedAt", "DeliverAt", "State",
            "Error", "RetryCount"
        ];

        var readers = new Queue<DbDataReader>(
        [
            new FakeStorageDbDataReader(
            [
                [idC, "t3", DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, tLate, DBNull.Value, DBNull.Value, 1, DBNull.Value, 0, DBNull.Value],
                [idB, "t2", new byte[] { 2 }, "c2", "k2", new byte[] { 3 }, tEarly, tLate, tLate, 3, "err", 2, 12L],
                [idA, "t1", new byte[] { 1 }, "c1", "k1", new byte[] { 4 }, tEarly, DBNull.Value, DBNull.Value, 0, DBNull.Value, 0, 5L]
            ], cols),
            new FakeStorageDbDataReader(Array.Empty<object?[]>(), cols),
            new FakeStorageDbDataReader([[9L, idA, "t1", new byte[] { 1 }, "c-got", "k-got", new byte[] { 2 }, tEarly, tLate, tLate, 0, "err-got", 1]], colsFenceFirst),
            new FakeStorageDbDataReader([[idB, "t2", new byte[] { 2 }, DBNull.Value, DBNull.Value, new byte[] { 3 }, tEarly, DBNull.Value, DBNull.Value, 0, DBNull.Value, 0]], colsNoFence),
            new FakeStorageDbDataReader(Array.Empty<object?[]>(), colsNoFence)
        ]);
        var scalars = new Queue<object?>([3, 42L]);

        var conn = new FakeStorageDbConnection(ConnectionState.Closed)
        {
            OnExecuteReader = _ => readers.Dequeue(),
            OnExecuteScalar = _ => scalars.Dequeue()
        };

        var repo = SqlServerOutboxRepository.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { MaxMessageAge = TimeSpan.Zero, ReclaimBatchLimit = 0, MaxRetryCount = 5 }));

        var fetched = await repo.FetchPendingAsync(10);
        fetched.Should().HaveCount(3);
        fetched[0].Id.Should().Be(idA);
        fetched[0].Payload.ToArray().Should().Equal([1]);
        fetched[0].CorrelationId.Should().Be("c1");
        fetched[0].CausationId.Should().Be("k1");
        fetched[0].Headers.ToArray().Should().Equal([4]);
        fetched[0].ProcessedAt.Should().BeNull();
        fetched[0].DeliverAt.Should().BeNull();
        fetched[0].Error.Should().BeNull();
        fetched[1].Id.Should().Be(idB);
        fetched[1].ProcessedAt.Should().Be(tLate);
        fetched[1].DeliverAt.Should().Be(tLate);
        fetched[1].Error.Should().Be("err");
        fetched[1].FencingToken.Should().Be(12L);
        fetched[2].Id.Should().Be(idC);
        fetched[2].FencingToken.Should().Be(0);
        fetched[2].Payload.ToArray().Should().Equal("{}"u8.ToArray());
        fetched[2].Headers.ToArray().Should().Equal("{}"u8.ToArray());
        conn.ExecutedCommands[0].CommandText.Should().Contain("UPDATE");
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@BatchSize" && Equals(p.Value, 10));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@OwnerId");
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@MaxAgeSeconds" && Equals(p.Value, 1));

        (await repo.FetchPendingAsync(10)).Should().BeEmpty();
        var got1 = await repo.GetMessageAsync(idA);
        got1.Should().NotBeNull();
        got1!.FencingToken.Should().Be(9L);
        got1.CorrelationId.Should().Be("c-got");
        got1.CausationId.Should().Be("k-got");
        got1.ProcessedAt.Should().Be(tLate);
        got1.DeliverAt.Should().Be(tLate);
        got1.Error.Should().Be("err-got");
        conn.ExecutedCommands[^1].CommandText.Should().Contain("SELECT TOP (1)").And.NotContain("created_at = @CreatedAt");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@Id" && Equals(p.Value, idA));

        var gotNoFence = await repo.GetMessageAsync(idA, tEarly);
        gotNoFence.Should().NotBeNull();
        gotNoFence!.FencingToken.Should().Be(0);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("created_at = @CreatedAt");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@Id" && Equals(p.Value, idA));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@CreatedAt" && Equals(p.Value, tEarly));
        (await repo.GetMessageAsync(idA, tLate)).Should().BeNull();

        (await repo.ReclaimStaleMessagesAsync(TimeSpan.FromSeconds(-5))).Should().Be(3);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("UPDATE").And.Contain("m.retry_count + 1 >= @MaxRetryCount");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@StaleSeconds" && Equals(p.Value, 0));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@ReclaimLimit" && Equals(p.Value, 1));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@MaxRetryCount" && Equals(p.Value, 5));

        (await repo.GetPendingCountAsync()).Should().Be(42L);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("COUNT_BIG(*)");
    }

    [Fact]
    public async Task DispatchFailRenewReleaseAndPurge_ChunkOver500AndRespectGuards()
    {
        var nonQueries = new Queue<int>();
        for (int i = 0; i < 20; i++) nonQueries.Enqueue(i + 1);

        var conn = new FakeStorageDbConnection(ConnectionState.Closed)
        {
            OnExecuteNonQuery = _ => nonQueries.Dequeue()
        };
        var repoSoft = SqlServerOutboxRepository.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { DeleteOnDispatch = false, MaxBackoffSeconds = 0 }));
        var repoDelete = SqlServerOutboxRepository.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { DeleteOnDispatch = true }));

        var bigBatch = new List<OutboxMessage>(502);
        for (int i = 0; i < 502; i++) bigBatch.Add(CreateMsg());

        await repoSoft.MarkAsDispatchedAsync(Array.Empty<OutboxMessage>());
        await repoSoft.MarkAsFailedAsync(Array.Empty<OutboxMessage>(), "e");
        (await repoSoft.RenewLeaseAsync(Array.Empty<OutboxMessage>(), TimeSpan.FromSeconds(10))).Should().Be(0);
        await repoSoft.ReleaseInFlightAsync(Array.Empty<OutboxMessage>());
        (await repoSoft.PurgeDispatchedMessagesAsync(DateTimeOffset.UtcNow, batchSize: 0)).Should().Be(0);
        conn.ExecutedCommands.Should().BeEmpty();
        conn.OpenAsyncCount.Should().Be(0);

        await Assert.ThrowsAsync<ArgumentNullException>(() => repoSoft.MarkAsDispatchedAsync(null!).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => repoSoft.MarkAsFailedAsync(null!, "e").AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => repoSoft.RenewLeaseAsync(null!, TimeSpan.FromSeconds(1)).AsTask());
        (await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => repoSoft.RenewLeaseAsync(bigBatch, TimeSpan.Zero).AsTask())).Message.Should().Contain("Lease extension");
        await Assert.ThrowsAsync<ArgumentNullException>(() => repoSoft.ReleaseInFlightAsync(null!).AsTask());

        // Cancel mid-batch after chunk 1 -> chunk 2 must stop at cancellationToken.ThrowIfCancellationRequested()
        var origNonQuery = conn.OnExecuteNonQuery;
        foreach (Func<CancellationToken, Task> op in new Func<CancellationToken, Task>[]
        {
            ct => repoSoft.MarkAsDispatchedAsync(bigBatch, ct).AsTask(),
            ct => repoSoft.MarkAsFailedAsync(bigBatch, "e", false, ct).AsTask(),
            ct => repoSoft.RenewLeaseAsync(bigBatch, TimeSpan.FromSeconds(5), ct).AsTask(),
            ct => repoSoft.ReleaseInFlightAsync(bigBatch, null, ct).AsTask()
        })
        {
            using var midCts = new CancellationTokenSource();
            int execCount = 0;
            conn.OnExecuteNonQuery = _ => { execCount++; midCts.Cancel(); return 1; };
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => op(midCts.Token));
            execCount.Should().Be(1);
        }
        conn.OnExecuteNonQuery = origNonQuery;
        conn.ExecutedCommands.Clear();

        var exact500 = bigBatch.Take(500).ToList();
        await repoSoft.MarkAsDispatchedAsync(exact500);
        conn.ExecutedCommands.Should().HaveCount(1); // exact 500 = 1 chunk!
        conn.ExecutedCommands[0].CommandText.Should().Contain("SET    m.state        = 2").And.Contain("(@Id0,@CreatedAt0,@Fence0),(@Id1,@CreatedAt1,@Fence1)");
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@Id0" && Equals(p.Value, exact500[0].Id));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@CreatedAt0" && Equals(p.Value, exact500[0].CreatedAt));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@Fence0" && Equals(p.Value, exact500[0].FencingToken));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@Id499");
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "@OwnerId");

        int cmdsBefore500Ops = conn.ExecutedCommands.Count;
        await repoSoft.MarkAsFailedAsync(exact500, "err", isDeadLetter: false);
        await repoSoft.RenewLeaseAsync(exact500, TimeSpan.FromSeconds(10));
        await repoSoft.ReleaseInFlightAsync(exact500);
        (conn.ExecutedCommands.Count - cmdsBefore500Ops).Should().Be(3);

        await repoSoft.MarkAsDispatchedAsync(bigBatch); // 502 = 2 chunks
        await repoDelete.MarkAsDispatchedAsync([bigBatch[0]]);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("DELETE m");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@OwnerId");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@Id0" && Equals(p.Value, bigBatch[0].Id));

        await repoSoft.MarkAsFailedAsync(bigBatch, null!, isDeadLetter: true);
        var failDlqCmd = conn.ExecutedCommands[^1];
        failDlqCmd.CommandText.Should().Contain("SET    m.state       = @State");
        failDlqCmd.Parameters.Should().Contain(p => p.Name == "@State" && Equals(p.Value, 4));
        failDlqCmd.Parameters.Should().Contain(p => p.Name == "@Error" && Equals(p.Value, DBNull.Value));
        failDlqCmd.RawParameters!.OfType<Microsoft.Data.SqlClient.SqlParameter>().Single(p => p.ParameterName == "@Error").Size.Should().Be(-1);
        failDlqCmd.Parameters.Should().Contain(p => p.Name == "@MaxBackoffSeconds" && Equals(p.Value, 1));
        failDlqCmd.Parameters.Should().Contain(p => p.Name == "@OwnerId");

        await repoSoft.MarkAsFailedAsync([bigBatch[0]], "retryable", isDeadLetter: false);
        var failRetryCmd = conn.ExecutedCommands[^1];
        failRetryCmd.Parameters.Should().Contain(p => p.Name == "@State" && Equals(p.Value, 3));
        failRetryCmd.Parameters.Should().Contain(p => p.Name == "@Error" && Equals(p.Value, "retryable"));

        var renewed = await repoSoft.RenewLeaseAsync(bigBatch, TimeSpan.FromSeconds(30));
        renewed.Should().BeGreaterThan(0);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("SET    m.updated_at = SYSDATETIMEOFFSET()");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@OwnerId");

        var relAt = DateTimeOffset.UtcNow.AddSeconds(10);
        await repoSoft.ReleaseInFlightAsync(bigBatch, deliverAt: relAt);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("SET    m.state      = 0");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@DeliverAt" && Equals(p.Value, relAt));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@OwnerId");

        await repoSoft.ReleaseInFlightAsync([bigBatch[0]], deliverAt: null);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@DeliverAt" && Equals(p.Value, DBNull.Value));

        var cutoff = DateTimeOffset.UtcNow.AddDays(-1);
        int closedPurgeBefore = conn.DisposeAsyncCount;
        await repoSoft.PurgeDispatchedMessagesAsync(cutoff, batchSize: 100);
        conn.DisposeAsyncCount.Should().Be(closedPurgeBefore + 1);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("DELETE TOP (@BatchSize)");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@Cutoff" && Equals(p.Value, cutoff));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@BatchSize" && Equals(p.Value, 100));

        // Open connection branch on PurgeDispatchedMessagesAsync does not dispose
        var openConn = new FakeStorageDbConnection(ConnectionState.Open) { OnExecuteNonQuery = _ => 7 };
        var openRepo = SqlServerOutboxRepository.CreateForTesting(() => openConn);
        (await openRepo.PurgeDispatchedMessagesAsync(DateTimeOffset.UtcNow, 50)).Should().Be(7);
        openConn.OpenAsyncCount.Should().Be(0);
        openConn.DisposeAsyncCount.Should().Be(0);
    }

    [Fact]
    public async Task SqlServerDeadLetterRepository_AllMethodsAndGuards_BehaveAsContracted()
    {
        var opts = new TestOptionsMonitor(new OutboxRuntimeOptions { SchemaName = "", TableName = "orders" });
        Action nullFactory = () => _ = new SqlServerDeadLetterRepository(null!, opts);
        nullFactory.Should().Throw<ArgumentNullException>();
        Action nullOpts = () => _ = new SqlServerDeadLetterRepository(() => new FakeStorageDbConnection(), null!);
        nullOpts.Should().Throw<ArgumentNullException>();

        var conn = new FakeStorageDbConnection(ConnectionState.Closed);
        var tx = new FakeStorageDbTransaction(conn);
        var now = new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero);
        var dlqId = Guid.NewGuid();
        var origId = Guid.NewGuid();

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader(
        [
            [dlqId, origId, "OrderEvt", "{\"x\":1}", null, null, null, now, now.AddMinutes(1), 4, null, null],
            [Guid.NewGuid(), Guid.NewGuid(), "OrderEvt2", null, "c", "k", "{\"h\":1}", now, now, 2, "MaxRetries", "boom"]
        ], []);

        var dlq = SqlServerDeadLetterRepository.CreateForTesting(() => conn, opts);
        dlq.IsFirstPartyImplementation.Should().BeTrue();
        var msg1 = new DeadLetterMessage(dlqId, origId, "OrderEvt", "{}"u8.ToArray(), null, null, "{}"u8.ToArray(), now, now, 4, null!, null);
        var msg2 = new DeadLetterMessage(Guid.NewGuid(), Guid.NewGuid(), "OrderEvt2", "{\"p\":1}"u8.ToArray(), "c1", "k1", "{\"h\":1}"u8.ToArray(), now, now, 2, "CustomReason", "last-err");

        int dispBefore = conn.DisposeAsyncCount;
        await dlq.InsertAsync(msg1);
        conn.DisposeAsyncCount.Should().Be(dispBefore + 1);
        var insCmd1 = conn.ExecutedCommands[^1];
        insCmd1.CommandText.Should().Contain("INSERT INTO [dbo].[orders_dead_letters]");
        insCmd1.Transaction.Should().BeNull();
        insCmd1.Parameters.Should().Contain(p => p.Name == "@Id" && Equals(p.Value, dlqId));
        insCmd1.Parameters.Should().Contain(p => p.Name == "@OriginalMessageId" && Equals(p.Value, origId));
        insCmd1.Parameters.Should().Contain(p => p.Name == "@Type" && Equals(p.Value, "OrderEvt"));
        insCmd1.Parameters.Should().Contain(p => p.Name == "@Payload" && Equals(p.Value, "{}"));
        insCmd1.Parameters.Should().Contain(p => p.Name == "@CorrelationId" && Equals(p.Value, DBNull.Value));
        insCmd1.Parameters.Should().Contain(p => p.Name == "@CausationId" && Equals(p.Value, DBNull.Value));
        insCmd1.Parameters.Should().Contain(p => p.Name == "@HeadersJson" && Equals(p.Value, "{}"));
        insCmd1.Parameters.Should().Contain(p => p.Name == "@CreatedAt" && Equals(p.Value, now));
        insCmd1.Parameters.Should().Contain(p => p.Name == "@RetryCount" && Equals(p.Value, 4));
        insCmd1.Parameters.Should().Contain(p => p.Name == "@ErrorReason" && Equals(p.Value, "Unknown"));
        insCmd1.Parameters.Should().Contain(p => p.Name == "@LastError" && Equals(p.Value, DBNull.Value));

        await dlq.InsertAsync(msg2, new TestTxContext(conn, tx));
        conn.DisposeAsyncCount.Should().Be(dispBefore + 1); // tx path must NOT dispose
        var insCmd2 = conn.ExecutedCommands[^1];
        insCmd2.Transaction.Should().BeSameAs(tx);
        insCmd2.Parameters.Should().Contain(p => p.Name == "@CorrelationId" && Equals(p.Value, "c1"));
        insCmd2.Parameters.Should().Contain(p => p.Name == "@CausationId" && Equals(p.Value, "k1"));
        insCmd2.Parameters.Should().Contain(p => p.Name == "@ErrorReason" && Equals(p.Value, "CustomReason"));
        insCmd2.Parameters.Should().Contain(p => p.Name == "@LastError" && Equals(p.Value, "last-err"));

        var list = await dlq.GetAsync(10, now);
        list.Should().HaveCount(2);
        list[0].Reason.Should().Be("Unknown");
        list[0].Payload.ToArray().Should().Equal("{\"x\":1}"u8.ToArray());
        list[0].CorrelationId.Should().BeNull();
        list[0].CausationId.Should().BeNull();
        list[0].Headers.ToArray().Should().Equal("{}"u8.ToArray());
        list[0].LastError.Should().BeNull();
        list[1].Reason.Should().Be("MaxRetries");
        list[1].Payload.ToArray().Should().Equal("{}"u8.ToArray());
        list[1].CorrelationId.Should().Be("c");
        list[1].CausationId.Should().Be("k");
        list[1].Headers.ToArray().Should().Equal("{\"h\":1}"u8.ToArray());
        list[1].LastError.Should().Be("boom");
        conn.ExecutedCommands[^1].CommandText.Should().Contain("SELECT TOP (@Limit)").And.Contain("FROM [dbo].[orders_dead_letters]");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@Limit" && Equals(p.Value, 10));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@After" && Equals(p.Value, now));

        await dlq.GetAsync(5, null);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@After" && Equals(p.Value, DBNull.Value));

        await dlq.DeleteAsync(dlqId);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("DELETE FROM [dbo].[orders_dead_letters] WHERE id = @Id");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@Id" && Equals(p.Value, dlqId));

        await dlq.PurgeAsync(now);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("DELETE FROM [dbo].[orders_dead_letters] WHERE dead_lettered_at < @OlderThan");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "@OlderThan" && Equals(p.Value, now));

        var schemaDlq = SqlServerDeadLetterRepository.CreateForTesting(() => conn, new TestOptionsMonitor(new OutboxRuntimeOptions { SchemaName = "billing", TableName = "orders" }));
        await schemaDlq.DeleteAsync(dlqId);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("DELETE FROM [billing].[orders_dead_letters]");

        var pubDlq = new SqlServerDeadLetterRepository(() => new FakeStorageDbConnection(), opts);
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubDlq.DeleteAsync(dlqId).AsTask())).Message.Should().Contain("SqlConnection");
        await Assert.ThrowsAsync<InvalidOperationException>(() => pubDlq.InsertAsync(msg1, new TestTxContext(conn, tx)).AsTask());
        await Assert.ThrowsAsync<InvalidOperationException>(() => pubDlq.InsertAsync(msg1, new TestTxContext("not-conn", tx)).AsTask());

        using var realSqlConn = new SqlConnection();
        using var bulkCopy = new SqlBulkCopy(realSqlConn);
        SqlServerOutboxRepository.ConfigureBulkCopy(bulkCopy, "[billing].[orders_outbox]");
        bulkCopy.DestinationTableName.Should().Be("[billing].[orders_outbox]");
        bulkCopy.ColumnMappings.Cast<SqlBulkCopyColumnMapping>()
            .Select(m => (m.SourceColumn, m.DestinationColumn))
            .Should().Equal(
                ("id", "id"),
                ("type", "type"),
                ("payload", "payload"),
                ("correlation_id", "correlation_id"),
                ("causation_id", "causation_id"),
                ("headers_json", "headers_json"),
                ("state", "state"),
                ("created_at", "created_at"),
                ("updated_at", "updated_at"),
                ("deliver_at", "deliver_at"),
                ("fencing_token", "fencing_token"));

        var pubRepo = new SqlServerOutboxRepository(() => realSqlConn, Options.Create(new OutboxRuntimeOptions()));
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubRepo.InsertAsync(CreateMsg(), new TestTxContext(realSqlConn, tx)).AsTask()))
            .Message.Should().Contain("Active SqlTransaction is required");

        var testRepo = SqlServerOutboxRepository.CreateForTesting(() => conn, Options.Create(new OutboxRuntimeOptions()));
        var sampleMsg = new OutboxMessage(Guid.NewGuid(), "OrderCreated", new byte[] { 7, 8 }, "c", "k", new byte[] { 9, 10 }, now, null, null, OutboxMessageStatus.Pending, 0, null);
        await testRepo.InsertAsync(sampleMsg, new TestTxContext(conn, tx));
        var insSqlCmd = conn.ExecutedCommands[^1];
        ((byte[])insSqlCmd.Parameters.Single(p => p.Name == "@Payload").Value!).Should().Equal(7, 8);
        ((byte[])insSqlCmd.Parameters.Single(p => p.Name == "@HeadersJson").Value!).Should().Equal(9, 10);

        (await Assert.ThrowsAsync<InvalidOperationException>(() => testRepo.InsertBatchAsync(new[] { sampleMsg }, new TestTxContext(conn, tx)).AsTask()))
            .Message.Should().Contain("SqlBulkCopy requires a SqlConnection and SqlTransaction.");

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader(Array.Empty<object?[]>(), ["Id"]);
        await testRepo.FetchPendingAsync(5);
        ((Guid)conn.ExecutedCommands[^1].Parameters.Single(p => p.Name == "@OwnerId").Value!).Should().NotBe(Guid.Empty);

        await testRepo.MarkAsFailedAsync([sampleMsg], "err", false);
        ((Guid)conn.ExecutedCommands[^1].Parameters.Single(p => p.Name == "@OwnerId").Value!).Should().NotBe(Guid.Empty);

        await testRepo.RenewLeaseAsync([sampleMsg], TimeSpan.FromSeconds(10));
        ((Guid)conn.ExecutedCommands[^1].Parameters.Single(p => p.Name == "@OwnerId").Value!).Should().NotBe(Guid.Empty);

        await testRepo.ReleaseInFlightAsync([sampleMsg], null);
        ((Guid)conn.ExecutedCommands[^1].Parameters.Single(p => p.Name == "@OwnerId").Value!).Should().NotBe(Guid.Empty);
    }
}
