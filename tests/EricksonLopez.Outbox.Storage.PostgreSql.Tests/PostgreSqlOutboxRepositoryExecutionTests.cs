// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;
using Xunit;

namespace EricksonLopez.Outbox.Storage.PostgreSql.Tests;

[Trait("Category", "Unit")]
public sealed class PostgreSqlOutboxRepositoryExecutionTests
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
        string? corr = "c",
        string? caus = "k",
        DateTimeOffset? deliverAt = null,
        string? tenantId = null,
        string? companyId = null,
        byte[]? headers = null,
        long fence = 4) =>
        new(
            id ?? Guid.NewGuid(),
            "order.evt",
            "{\"a\":1}"u8.ToArray(),
            corr,
            caus,
            headers ?? "{\"h\":1}"u8.ToArray(),
            new DateTimeOffset(2026, 12, 18, 10, 0, 0, TimeSpan.Zero),
            null,
            deliverAt,
            OutboxMessageStatus.Pending,
            0,
            null)
        {
            TenantId = tenantId,
            CompanyId = companyId,
            FencingToken = fence
        };

    [Fact]
    public void ConstructorsAndValidation_CoverTenantFunctionsAndColumns()
    {
        using var ds = NpgsqlDataSource.Create("Host=localhost;Database=t;Username=u;Password=p");

        Action nullDs = () => _ = new PostgreSqlOutboxRepository(null!);
        nullDs.Should().Throw<ArgumentNullException>().WithParameterName("dataSource");

        Action badSchema = () => _ = new PostgreSqlOutboxRepository(ds, Options.Create(new OutboxRuntimeOptions { SchemaName = "bad-schema" }));
        badSchema.Should().Throw<ArgumentException>();

        Action badTable = () => _ = new PostgreSqlOutboxRepository(ds, Options.Create(new OutboxRuntimeOptions { TableName = "bad-table" }));
        badTable.Should().Throw<ArgumentException>();

        Action badTenantCol = () => _ = new PostgreSqlOutboxRepository(ds, null, Options.Create(new PostgreSqlStorageOptions { EnableTenantColumn = true, TenantColumnName = "bad-col" }));
        badTenantCol.Should().Throw<ArgumentException>();

        Action badLockCol = () => _ = new PostgreSqlOutboxRepository(ds, null, Options.Create(new PostgreSqlStorageOptions { LockOwnerColumnName = "bad-col" }));
        badLockCol.Should().Throw<ArgumentException>();

        Action badLeaseExpCol = () => _ = new PostgreSqlOutboxRepository(ds, null, Options.Create(new PostgreSqlStorageOptions { LeaseExpirationColumnName = "bad-col" }));
        badLeaseExpCol.Should().Throw<ArgumentException>();

        Action badTenantFallback = () => _ = new PostgreSqlOutboxRepository(ds, null, Options.Create(new PostgreSqlStorageOptions { TenantInsertFallbackSqlFunction = "DROP TABLE x" }));
        badTenantFallback.Should().Throw<ArgumentException>();

        Action badCompanyFallback = () => _ = new PostgreSqlOutboxRepository(ds, null, Options.Create(new PostgreSqlStorageOptions { CompanyInsertFallbackSqlFunction = "DROP TABLE x" }));
        badCompanyFallback.Should().Throw<ArgumentException>();

        Action badClaimFn = () => _ = new PostgreSqlOutboxRepository(ds, null, Options.Create(new PostgreSqlStorageOptions { ClaimPendingFunctionName = "bad-fn!" }));
        badClaimFn.Should().Throw<ArgumentException>();

        Action badSchemaFn = () => _ = new PostgreSqlOutboxRepository(ds, null, Options.Create(new PostgreSqlStorageOptions { CompleteMessageFunctionName = "bad.fn!" }));
        badSchemaFn.Should().Throw<ArgumentException>();
    }

    [Fact]
    public async Task PostgreSqlOutboxRepository_CrudBatchFunctionsAndRlsBranches_ExecuteCleanly()
    {
        var conn = new FakeStorageDbConnection(ConnectionState.Closed);
        var otherConn = new FakeStorageDbConnection(ConnectionState.Closed);
        var tx = new FakeStorageDbTransaction(conn);
        var otherTx = new FakeStorageDbTransaction(otherConn);

        var id1 = Guid.NewGuid();
        var id2 = Guid.NewGuid();
        var dto = new DateTimeOffset(2026, 12, 18, 10, 0, 0, TimeSpan.Zero);
        var tenantGuid = Guid.NewGuid().ToString("D");
        var companyGuid = Guid.NewGuid().ToString("D");

        string[] cols =
        [
            "id", "type", "payload", "correlation_id", "causation_id",
            "headers_json", "created_at", "processed_at", "deliver_at",
            "state", "error", "retry_count", "fencing_token", "tenant_id", "company_id"
        ];
        var hdrJson = Encoding.UTF8.GetBytes("{\"x-tenant-id\":\"hdr-t\",\"x-company-id\":\"hdr-c\",\"nested\":{\"a\":1},\"arr\":[1,2]}");
        var badHdrJson = Encoding.UTF8.GetBytes("{malformed");

        var readers = new Queue<DbDataReader>(
        [
            // FetchPending with SQL + invalid state filtered out (state=99) + header extraction
            new FakeStorageDbDataReader(
            [
                [id1, "t1", new byte[] { 1 }, "c1", "k1", hdrJson, dto, dto, dto, 1, "err", 2, 7L, DBNull.Value, DBNull.Value],
                [id2, "t2", DBNull.Value, DBNull.Value, DBNull.Value, badHdrJson, dto, DBNull.Value, DBNull.Value, 99, DBNull.Value, 0, DBNull.Value, DBNull.Value, DBNull.Value]
            ], cols),
            // FetchPending via stored function
            new FakeStorageDbDataReader(
            [
                [id2, "t2", new byte[] { 2 }, null, null, Array.Empty<byte>(), dto, null, null, 0, null, 0, 0L, tenantGuid, companyGuid]
            ], cols),
            // FetchPendingWithTenantContextAsync
            new FakeStorageDbDataReader(
            [
                [id1, "t1", new byte[] { 1 }, null, null, Array.Empty<byte>(), dto, null, null, 0, null, 0, 0L, DBNull.Value, DBNull.Value]
            ], cols),
            // GetMessageAsync found + missing
            new FakeStorageDbDataReader([[id1, "t1", new byte[] { 1 }, null, null, Array.Empty<byte>(), dto, null, null, 0, null, 0, 1L, DBNull.Value, DBNull.Value]], cols),
            new FakeStorageDbDataReader(Array.Empty<object?[]>(), cols)
        ]);

        var scalars = new Queue<object?>([3, 15L, 25L, DBNull.Value]);
        var nonQueries = new Queue<int>();
        for (int i = 0; i < 30; i++) nonQueries.Enqueue(2);

        conn.OnExecuteReader = _ => readers.Dequeue();
        conn.OnExecuteScalar = _ => scalars.Dequeue();
        conn.OnExecuteNonQuery = _ => nonQueries.Dequeue();

        var bulkCalled = 0;
        var rtUuid = Options.Create(new OutboxRuntimeOptions { SchemaName = "core", TableName = "messages", DeleteOnDispatch = true, LargeTableThreshold = 10 });
        var pgUuid = Options.Create(new PostgreSqlStorageOptions
        {
            EnableTenantColumn = true,
            TenantColumnName = "tenant_id",
            TenantColumnIsUuid = true,
            TenantInsertFallbackSqlFunction = "core.current_tenant_id()",
            UseBinaryPayload = true,
            UseSkipLocked = true,
            LockOwnerColumnIsText = true,
            LeaseExpirationColumnName = "locked_until",
            WorkerSessionContextCallback = (_, _, _) => ValueTask.CompletedTask
        });

        var repoUuid = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn, rtUuid, pgUuid,
            (_, records, _, _) => { bulkCalled += records.Count; return Task.CompletedTask; });

        var mFull = CreateMsg(tenantId: tenantGuid, companyId: companyGuid, deliverAt: dto.AddMinutes(5));
        var mEmpty = CreateMsg(corr: null, caus: null, headers: Array.Empty<byte>(), tenantId: "not-a-guid");
        await repoUuid.InsertAsync(mFull, new TestTxContext(conn, tx));
        await repoUuid.InsertAsync(mEmpty, new TestTxContext(conn, tx));
        conn.ExecutedCommands[0].CommandText.Should().Contain("INSERT INTO \"core\".\"messages\"");
        conn.ExecutedCommands[0].Transaction.Should().BeSameAs(tx);
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "Id" && Equals(p.Value, mFull.Id));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "CorrelationId" && Equals(p.Value, "c"));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "CausationId" && Equals(p.Value, "k"));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "DeliverAt" && Equals(p.Value, mFull.DeliverAt));
        conn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "CorrelationId" && Equals(p.Value, DBNull.Value));
        conn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "CausationId" && Equals(p.Value, DBNull.Value));
        conn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "DeliverAt" && Equals(p.Value, DBNull.Value));

        await repoUuid.InsertBatchAsync(ReadOnlyMemory<OutboxMessage>.Empty, new TestTxContext(conn, tx));
        int beforePgBatch = conn.ExecutedCommands.Count;
        await repoUuid.InsertBatchAsync(new[] { mFull, mEmpty }, new TestTxContext(conn, tx));
        conn.ExecutedCommands.Count.Should().BeGreaterThan(beforePgBatch);
        conn.ExecutedCommands[beforePgBatch].CommandText.Should().Contain("unnest(");

        await repoUuid.InsertBulkAsync(Array.Empty<OutboxMessage>());
        await repoUuid.InsertBulkAsync([mFull]);
        await repoUuid.InsertBulkAsync(Array.Empty<OutboxMessage>(), new TestTxContext(conn, tx));
        await repoUuid.InsertBulkAsync([mEmpty], new TestTxContext(conn, tx));
        bulkCalled.Should().Be(2);

        var list1 = await repoUuid.FetchPendingAsync(10);
        list1.Should().ContainSingle(); // state=99 filtered out
        list1[0].TenantId.Should().Be("hdr-t");
        list1[0].CompanyId.Should().Be("hdr-c");
        list1[0].FencingToken.Should().Be(7L);

        // Text tenant + stored functions + batch commands
        var pgFns = Options.Create(new PostgreSqlStorageOptions
        {
            EnableTenantColumn = true,
            TenantColumnName = "company_id",
            TenantColumnIsUuid = false,
            ClaimPendingFunctionName = "core.claim_pending",
            CompleteMessageFunctionName = "core.complete_one",
            FailMessageFunctionName = "core.fail_one",
            ReclaimStaleFunctionName = "core.reclaim_stale",
            GetPendingCountFunctionName = "core.get_pending_count"
        });
        var repoFns = PostgreSqlOutboxRepository.CreateForTesting(() => conn, rtUuid, pgFns);
        (await repoFns.FetchPendingAsync(5)).Should().ContainSingle();
        conn.ExecutedCommands[^1].CommandText.Should().Contain("\"core\".\"claim_pending\"");
        await repoFns.InsertAsync(CreateMsg(companyId: "comp-1"), new TestTxContext(conn, tx));
        await repoFns.InsertBatchAsync(new[] { mFull }, new TestTxContext(conn, tx));
        await repoFns.MarkAsDispatchedAsync([mFull]);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("\"core\".\"complete_one\"");
        await repoFns.MarkAsFailedAsync([mFull], new string('X', 4500), isDeadLetter: true); // tests TruncateError > 4000!
        conn.ExecutedCommands[^1].CommandText.Should().Contain("\"core\".\"fail_one\"");
        conn.ExecutedCommands[^1].Parameters.Single(p => p.Value is string s && s.StartsWith("XXXX", StringComparison.Ordinal)).Value!.ToString()!.Length.Should().BeLessThanOrEqualTo(4000);
        (await repoFns.ReclaimStaleMessagesAsync(TimeSpan.FromSeconds(10))).Should().Be(3);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("\"core\".\"reclaim_stale\"");
        (await repoFns.GetPendingCountAsync()).Should().Be(15L);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("\"core\".\"get_pending_count\"");

        // FetchPendingWithTenantContext + batch functions + standard worker ops
        var pgBatchFns = Options.Create(new PostgreSqlStorageOptions
        {
            CompleteMessagesBatchFunctionName = "complete_batch",
            FailMessagesBatchFunctionName = "fail_batch",
            LeaseExpirationColumnName = ""
        });
        var rtSoft = Options.Create(new OutboxRuntimeOptions { DeleteOnDispatch = false });
        var repoBatchFns = PostgreSqlOutboxRepository.CreateForTesting(() => conn, rtSoft, pgBatchFns);
        (await repoBatchFns.FetchPendingWithTenantContextAsync(5, "t-ctx")).Should().ContainSingle();
        conn.ExecutedCommands[^2].CommandText.Should().Contain("set_config");
        await repoBatchFns.MarkAsDispatchedAsync(Array.Empty<OutboxMessage>());
        await repoBatchFns.MarkAsDispatchedAsync([mFull]);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("complete_batch");
        await repoBatchFns.MarkAsFailedAsync(Array.Empty<OutboxMessage>(), "e");
        await repoBatchFns.MarkAsFailedAsync([mFull], "err", isDeadLetter: false);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("fail_batch");
        (await repoBatchFns.GetPendingCountAsync()).Should().Be(25L);
        (await repoBatchFns.GetPendingCountAsync()).Should().Be(0L); // DBNull scalar -> 0L

        // Standard SQL MarkAsDispatched, MarkAsFailed, RenewLease, ReleaseInFlight, GetMessage, Purge
        (await repoUuid.GetMessageAsync(id1, dto)).Should().NotBeNull();
        conn.ExecutedCommands[^1].CommandText.Should().Contain("FROM \"core\".\"messages\"");
        (await repoUuid.GetMessageAsync(id2)).Should().BeNull();
        await repoUuid.MarkAsDispatchedAsync([mFull]);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("DELETE FROM \"core\".\"messages\"");
        await repoUuid.MarkAsFailedAsync([mFull], "err", isDeadLetter: true);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("UPDATE \"core\".\"messages\"");
        (await repoUuid.RenewLeaseAsync(Array.Empty<OutboxMessage>(), TimeSpan.FromSeconds(5))).Should().Be(0);
        (await repoUuid.RenewLeaseAsync([mFull], TimeSpan.FromSeconds(15))).Should().Be(2);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("locked_until");
        await repoUuid.ReleaseInFlightAsync(Array.Empty<OutboxMessage>());
        await repoUuid.ReleaseInFlightAsync([mFull], dto);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("deliver_at = COALESCE");
        await repoUuid.ReleaseInFlightAsync([mFull], null);
        (await repoUuid.PurgeDispatchedMessagesAsync(dto, batchSize: 0)).Should().Be(0);
        (await repoUuid.PurgeDispatchedMessagesAsync(dto, batchSize: 100)).Should().Be(2);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("DELETE FROM \"core\".\"messages\"");

        // Error rollback paths
        var errConn = new FakeStorageDbConnection(ConnectionState.Open)
        {
            OnExecuteNonQuery = _ => throw new InvalidOperationException("db-err"),
            OnExecuteScalar = _ => throw new InvalidOperationException("db-err"),
            OnExecuteReader = _ => throw new InvalidOperationException("db-err")
        };
        var errRepo = PostgreSqlOutboxRepository.CreateForTesting(() => errConn, rtUuid, pgUuid);
        await Assert.ThrowsAsync<InvalidOperationException>(() => errRepo.FetchPendingAsync(1).AsTask());
        await Assert.ThrowsAsync<InvalidOperationException>(() => errRepo.FetchPendingWithTenantContextAsync(1, "t").AsTask());
        await Assert.ThrowsAsync<InvalidOperationException>(() => errRepo.GetMessageAsync(id1).AsTask());
        await Assert.ThrowsAsync<InvalidOperationException>(() => errRepo.PurgeDispatchedMessagesAsync(dto, 10).AsTask());
        await Assert.ThrowsAsync<InvalidOperationException>(() => errRepo.ReclaimStaleMessagesAsync(TimeSpan.FromSeconds(5)).AsTask());
        errConn.RollbackCount.Should().Be(5);

        // Validation guards
        await Assert.ThrowsAsync<ArgumentNullException>(() => repoUuid.InsertAsync(null!, new TestTxContext(conn, tx)).AsTask());
        await Assert.ThrowsAsync<InvalidOperationException>(() => repoUuid.InsertAsync(mFull, null!).AsTask());
        await Assert.ThrowsAsync<InvalidOperationException>(() => repoUuid.InsertAsync(mFull, new TestTxContext(conn, otherTx)).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => repoUuid.MarkAsDispatchedAsync(null!).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => repoUuid.MarkAsFailedAsync(null!, "e").AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => repoUuid.RenewLeaseAsync(null!, TimeSpan.FromSeconds(1)).AsTask());
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => repoUuid.RenewLeaseAsync([mFull], TimeSpan.Zero).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => repoUuid.ReleaseInFlightAsync(null!).AsTask());
    }

    [Fact]
    public async Task DeadLetterRlsAwareAndVersionValidator_AllPaths_BehaveAsContracted()
    {
        var conn = new FakeStorageDbConnection(ConnectionState.Closed);
        var tx = new FakeStorageDbTransaction(conn);
        var opts = new TestOptionsMonitor(new OutboxRuntimeOptions { SchemaName = "core", TableName = "messages" });
        var pgOpts = Options.Create(new PostgreSqlStorageOptions
        {
            UseBinaryPayload = true,
            MaxDeliveryRetries = 3,
            EnableTenantColumn = true,
            EnableCompanyColumn = true,
            TenantColumnIsUuid = true,
            CompanyColumnIsUuid = true
        });
        var now = new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero);
        var dlqId = Guid.NewGuid();
        var origId = Guid.NewGuid();

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader(
        [
            [dlqId, origId, "OrderEvt", null, null, null, null, now, now.AddMinutes(1), 4, "Reason1", null],
            [Guid.NewGuid(), Guid.NewGuid(), "OrderEvt2", new byte[] { 1 }, "c", "k", new byte[] { 2 }, now, now, 2, "Reason2", "boom"]
        ], []);
        conn.OnExecuteScalar = _ => origId;

        var dlq = PostgreSqlDeadLetterRepository.CreateForTesting(() => conn, opts, pgOpts);
        dlq.IsFirstPartyImplementation.Should().BeTrue();
        var dlqMsg = new DeadLetterMessage(dlqId, origId, "OrderEvt", "{}"u8.ToArray(), null, null, Array.Empty<byte>(), now, now, 3, null!, null);
        var dlqMsg2 = new DeadLetterMessage(Guid.NewGuid(), Guid.NewGuid(), "OrderEvt2", "{\"p\":1}"u8.ToArray(), "c", "k", "{\"h\":1}"u8.ToArray(), now, now, 2, "Custom", "err");

        int dlqDispBefore = conn.DisposeAsyncCount;
        await dlq.InsertAsync(dlqMsg);
        conn.DisposeAsyncCount.Should().Be(dlqDispBefore + 1);
        var dCmd1 = conn.ExecutedCommands[^1];
        dCmd1.CommandText.Should().Contain("INSERT INTO \"core\".\"messages_dead_letters\"");
        dCmd1.Transaction.Should().BeNull();
        dCmd1.Parameters.Should().Contain(p => p.Name == "Id" && Equals(p.Value, dlqId));
        dCmd1.Parameters.Should().Contain(p => p.Name == "OriginalMessageId" && Equals(p.Value, origId));
        dCmd1.Parameters.Should().Contain(p => p.Name == "Type" && Equals(p.Value, "OrderEvt"));
        dCmd1.Parameters.Should().Contain(p => p.Name == "CorrelationId" && Equals(p.Value, DBNull.Value));
        dCmd1.Parameters.Should().Contain(p => p.Name == "CausationId" && Equals(p.Value, DBNull.Value));
        dCmd1.Parameters.Should().Contain(p => p.Name == "CreatedAt" && Equals(p.Value, now));
        dCmd1.Parameters.Should().Contain(p => p.Name == "DeadLetteredAt" && Equals(p.Value, now));
        dCmd1.Parameters.Should().Contain(p => p.Name == "RetryCount" && Equals(p.Value, 3));
        dCmd1.Parameters.Should().Contain(p => p.Name == "ErrorReason" && Equals(p.Value, "Unknown"));
        dCmd1.Parameters.Should().Contain(p => p.Name == "LastError" && Equals(p.Value, DBNull.Value));

        await dlq.InsertAsync(dlqMsg2, new TestTxContext(conn, tx));
        conn.DisposeAsyncCount.Should().Be(dlqDispBefore + 1);
        conn.ExecutedCommands[^1].Transaction.Should().BeSameAs(tx);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "CorrelationId" && Equals(p.Value, "c"));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "CausationId" && Equals(p.Value, "k"));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "ErrorReason" && Equals(p.Value, "Custom"));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "LastError" && Equals(p.Value, "err"));

        var got = await dlq.GetAsync(10, now);
        got.Should().HaveCount(2);
        got[0].CorrelationId.Should().BeNull();
        got[1].CorrelationId.Should().Be("c");
        got[1].LastError.Should().Be("boom");
        conn.ExecutedCommands[^1].CommandText.Should().Contain("FROM \"core\".\"messages_dead_letters\"");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Limit" && Equals(p.Value, 10));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "After" && Equals(p.Value, now));

        await dlq.DeleteAsync(dlqId);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("DELETE FROM \"core\".\"messages_dead_letters\" WHERE id = @Id");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Id" && Equals(p.Value, dlqId));

        await dlq.PurgeAsync(now);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("DELETE FROM \"core\".\"messages_dead_letters\" WHERE dead_lettered_at < @OlderThan");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "OlderThan" && Equals(p.Value, now));

        (await dlq.MoveToDeadLetterAsync(origId, null!, null, 3)).Should().BeTrue();
        conn.ExecutedCommands[^1].CommandText.Should().Contain("WITH moved AS");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "ErrorReason" && Equals(p.Value, "Maximum retries exceeded"));
        (await dlq.MoveToDeadLetterAsync(origId, "r", "e", 3, new TestTxContext(conn, tx))).Should().BeTrue();
        conn.ExecutedCommands[^1].Transaction.Should().BeSameAs(tx);
        (await dlq.HandleFailedDeliveryAsync(origId, 0, "r", "e")).Should().BeFalse();
        (await dlq.HandleFailedDeliveryAsync(origId, 2, "r", "e")).Should().BeTrue();

        // RlsAwarePostgreSqlOutboxStorage dual-scope insert + chunking + delegation
        var rls = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { SchemaName = "core", TableName = "messages" }),
            Options.Create(new PostgreSqlStorageOptions
            {
                EnableTenantColumn = true,
                TenantColumnIsUuid = true,
                EnableCompanyColumn = true,
                CompanyColumnIsUuid = true,
                MaxInsertBatchChunkSize = 2
            }));
        var tGuid = Guid.NewGuid().ToString("D");
        var m1 = CreateMsg(tenantId: tGuid, companyId: Guid.NewGuid().ToString("D"), headers: Array.Empty<byte>());
        var m2 = CreateMsg(tenantId: "bad-guid", companyId: null);
        await rls.InsertAsync(m1, new TestTxContext(conn, tx));
        await rls.InsertBatchAsync(ReadOnlyMemory<OutboxMessage>.Empty, new TestTxContext(conn, tx));
        await rls.InsertBatchAsync(new[] { m1, m2, m1 }, new TestTxContext(conn, tx));
        await rls.MarkAsDispatchedAsync(Array.Empty<OutboxMessage>());
        await rls.MarkAsFailedAsync(Array.Empty<OutboxMessage>(), "e");
        (await rls.RenewLeaseAsync(Array.Empty<OutboxMessage>(), TimeSpan.FromSeconds(5))).Should().Be(0);
        await rls.ReleaseInFlightAsync(Array.Empty<OutboxMessage>());
        (await rls.PurgeDispatchedMessagesAsync(now, 0)).Should().Be(0);

        // PostgreSqlVersionValidator unit tests
        conn.OnExecuteScalar = _ => 160004;
        var validator = PostgreSqlVersionValidator.CreateForTesting(() => conn, NullLogger<PostgreSqlVersionValidator>.Instance);
        await validator.StartAsync(CancellationToken.None);
        await validator.StopAsync(CancellationToken.None);

        conn.OnExecuteScalar = _ => 140005;
        await Assert.ThrowsAsync<NotSupportedException>(() => validator.StartAsync(CancellationToken.None));

        conn.OnExecuteScalar = _ => throw new InvalidOperationException("transient down");
        await validator.StartAsync(CancellationToken.None);
    }
}
