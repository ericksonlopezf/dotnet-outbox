// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using Dapper;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace EricksonLopez.Outbox.Storage.Sqlite.Tests;

public sealed class ForensicSqliteRegressionTests : IDisposable
{
    private readonly string _connectionString;
    private readonly SqliteConnection _keepAlive;

    public ForensicSqliteRegressionTests()
    {
        _connectionString = $"Data Source=forensic_sqlite_{Guid.NewGuid():N};Mode=Memory;Cache=Shared";
        _keepAlive = new SqliteConnection(_connectionString);
        _keepAlive.Open();
        SqliteTestDatabase.EnsureSchema(_keepAlive);
    }

    public void Dispose() => _keepAlive.Dispose();

    [Fact]
    public async Task MarkAsFailedAsync_HonorsExponentialBackoff_WithoutAsciiSpaceVsTRetryStorm_AndHonorsDeleteOnDispatchFalse()
    {
        var opts = Options.Create(new OutboxRuntimeOptions { DeleteOnDispatch = false });
        var repo = new SqliteOutboxRepository(() => new SqliteConnection(_connectionString), opts);

        var msg = new OutboxMessage(
            Id: Guid.NewGuid(),
            MessageType: "order.created.v1",
            Payload: Encoding.UTF8.GetBytes("{\"ok\":true}"),
            CorrelationId: "c1",
            CausationId: null,
            Headers: Encoding.UTF8.GetBytes("{}"),
            CreatedAt: DateTimeOffset.UtcNow,
            ProcessedAt: null,
            DeliverAt: null,
            Status: OutboxMessageStatus.Pending,
            RetryCount: 0,
            Error: null);

        await using (var conn = new SqliteConnection(_connectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await repo.InsertAsync(msg, tx.ToOutboxContext());
            await tx.CommitAsync();
        }

        var claimed = await repo.FetchPendingAsync(10);
        claimed.Should().HaveCount(1);

        await repo.MarkAsFailedAsync(claimed, "transient failure", isDeadLetter: false);

        // Immediately poll: backoff for retry 1 is >= 2s in the future, so message MUST NOT be fetched yet!
        var premature = await repo.FetchPendingAsync(10);
        premature.Should().BeEmpty("failed message with future deliver_at backoff must not be re-claimed immediately due to ' ' vs 'T' ASCII format mismatch");
    }

    [Fact]
    public async Task MarkAsDispatchedAsync_WhenDeleteOnDispatchIsFalse_TransitionsToDispatchedStatusInsteadOfDeleting()
    {
        var opts = Options.Create(new OutboxRuntimeOptions { DeleteOnDispatch = false });
        var repo = new SqliteOutboxRepository(() => new SqliteConnection(_connectionString), opts);

        var msg = new OutboxMessage(
            Id: Guid.NewGuid(),
            MessageType: "order.created.v1",
            Payload: Encoding.UTF8.GetBytes("{\"ok\":true}"),
            CorrelationId: "c1",
            CausationId: null,
            Headers: Encoding.UTF8.GetBytes("{}"),
            CreatedAt: DateTimeOffset.UtcNow,
            ProcessedAt: null,
            DeliverAt: null,
            Status: OutboxMessageStatus.Pending,
            RetryCount: 0,
            Error: null);

        await using (var conn = new SqliteConnection(_connectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await repo.InsertAsync(msg, tx.ToOutboxContext());
            await tx.CommitAsync();
        }

        var claimed = await repo.FetchPendingAsync(10);
        await repo.MarkAsDispatchedAsync(claimed);

        var persisted = await ((IOutboxRepository)repo).GetMessageAsync(msg.Id);
        persisted.Should().NotBeNull("DeleteOnDispatch=false must retain dispatched row with Status=Dispatched");
        persisted!.Status.Should().Be(OutboxMessageStatus.Dispatched);
    }

    [Fact]
    public async Task InsertAsync_WhenDbTransactionIsNull_ThrowsInvalidOperationException()
    {
        var repo = new SqliteOutboxRepository(() => new SqliteConnection(_connectionString));
        await using var conn = new SqliteConnection(_connectionString);
        await conn.OpenAsync();

        var nonTxCtx = new NullTxContext(conn);
        var msg = new OutboxMessage(
            Guid.NewGuid(), "t", Encoding.UTF8.GetBytes("{}"), null, null,
            Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow, null, null, 0, 0, null);

        Func<Task> act = async () => await repo.InsertAsync(msg, nonTxCtx);
        await act.Should().ThrowAsync<InvalidOperationException>("INV-002 forbids silent autocommit fallback when DbTransaction is null");
    }

    private sealed class NullTxContext(object conn) : IOutboxTransactionContext
    {
        public object Connection { get; } = conn;
        public object Transaction => null!;
    }

    [Fact]
    public async Task Repository_OptionsGuardsMultiChunkBatchBackoffCapOrderingPurgeAndTransactionValidation_Covered()
    {
        Action emptyTable = () => _ = new SqliteOutboxRepository(() => new SqliteConnection(_connectionString), Options.Create(new OutboxRuntimeOptions { TableName = "" }));
        emptyTable.Should().Throw<ArgumentException>().WithMessage("*Table name contains invalid characters*");

        // Custom table name & whitespace InstanceId -> generates Guid("D") owner_id
        await _keepAlive.ExecuteAsync(@"
            CREATE TABLE IF NOT EXISTS custom_outbox (
                id TEXT PRIMARY KEY, type TEXT NOT NULL, payload BLOB, correlation_id TEXT, causation_id TEXT,
                headers_json BLOB, created_at TEXT NOT NULL, updated_at TEXT NOT NULL, processed_at TEXT,
                deliver_at TEXT, state INTEGER NOT NULL, retry_count INTEGER NOT NULL DEFAULT 0,
                fencing_token INTEGER NOT NULL DEFAULT 0, owner_id TEXT, error TEXT);");

        var now = new DateTimeOffset(2026, 10, 5, 12, 0, 0, TimeSpan.Zero);
        var clock = new FakeTimeProvider(now);
        var customRepo = new SqliteOutboxRepository(
            () => new SqliteConnection(_connectionString),
            Options.Create(new OutboxRuntimeOptions { TableName = "custom_outbox", InstanceId = "   ", MaxBackoffSeconds = 0, ReclaimBatchLimit = 0, DeleteOnDispatch = false }),
            clock);

        await Assert.ThrowsAsync<ArgumentNullException>(() => customRepo.InsertAsync(null!, null!).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => customRepo.MarkAsDispatchedAsync(null!).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => customRepo.MarkAsFailedAsync(null!, "e").AsTask());
        var renewEx = await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => customRepo.RenewLeaseAsync(Array.Empty<OutboxMessage>(), TimeSpan.Zero).AsTask());
        renewEx.Message.Should().Contain("greater than TimeSpan.Zero");
        await Assert.ThrowsAsync<ArgumentNullException>(() => customRepo.ReleaseInFlightAsync(null!).AsTask());

        // ValidateTransaction error paths
        await Assert.ThrowsAsync<InvalidOperationException>(() => customRepo.InsertAsync(SqliteTestDatabase.CreateMessage(), null!).AsTask());
        var badConnCtx = new CustomTxContext("not-dbconn", null!);
        await Assert.ThrowsAsync<InvalidOperationException>(() => customRepo.InsertAsync(SqliteTestDatabase.CreateMessage(), badConnCtx).AsTask());

        await using (var connA = new SqliteConnection(_connectionString))
        await using (var connB = new SqliteConnection(_connectionString))
        {
            await connA.OpenAsync();
            await connB.OpenAsync();
            await using var txB = await connB.BeginTransactionAsync();
            var mismatchCtx = new CustomTxContext(connA, txB);
            var misEx = await Assert.ThrowsAsync<InvalidOperationException>(() => customRepo.InsertAsync(SqliteTestDatabase.CreateMessage(), mismatchCtx).AsTask());
            misEx.Message.Should().Contain("does not belong");
        }

        // Empty batch early returns + PurgeDispatchedMessagesAsync(<=0)
        await using (var conn = new SqliteConnection(_connectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await customRepo.InsertBatchAsync(ReadOnlyMemory<OutboxMessage>.Empty, tx.ToOutboxContext());
            await tx.CommitAsync();
        }
        await customRepo.MarkAsDispatchedAsync(Array.Empty<OutboxMessage>());
        await customRepo.MarkAsFailedAsync(Array.Empty<OutboxMessage>(), "e");
        (await customRepo.RenewLeaseAsync(Array.Empty<OutboxMessage>(), TimeSpan.FromMinutes(1))).Should().Be(0);
        await customRepo.ReleaseInFlightAsync(Array.Empty<OutboxMessage>());
        (await customRepo.PurgeDispatchedMessagesAsync(now, 0)).Should().Be(0);
        (await customRepo.PurgeDispatchedMessagesAsync(now, -1)).Should().Be(0);

        // Ordering: 2 messages with identical CreatedAt sorted by Id ascending
        var idHigh = new Guid("ffffffff-ffff-ffff-ffff-ffffffffffff");
        var idLow = new Guid("00000000-0000-0000-0000-000000000001");
        await using (var conn = new SqliteConnection(_connectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await customRepo.InsertAsync(SqliteTestDatabase.CreateMessage(id: idHigh, createdAt: now), tx.ToOutboxContext());
            await customRepo.InsertAsync(SqliteTestDatabase.CreateMessage(id: idLow, createdAt: now), tx.ToOutboxContext());
            await tx.CommitAsync();
        }

        var ordered = await customRepo.FetchPendingAsync(10);
        ordered.Select(x => x.Id).Should().Equal(idLow, idHigh);
        var ownerInDb = await _keepAlive.ExecuteScalarAsync<string>("SELECT owner_id FROM custom_outbox WHERE id = @Id", new { Id = idLow.ToString() });
        Guid.TryParse(ownerInDb, out _).Should().BeTrue();

        // Math.Max(1, MaxBackoffSeconds=0) -> retry 0 gets +1s backoff (NOT 0s!)
        await customRepo.MarkAsFailedAsync(new[] { ordered[0] }, "e", isDeadLetter: false);
        var failedLow = await customRepo.GetMessageAsync(idLow);
        failedLow!.DeliverAt.Should().Be(now.AddSeconds(1));

        // ReleaseInFlightAsync with explicit deliverAt sets DeliverAt
        var relAt = now.AddMinutes(30);
        await customRepo.ReleaseInFlightAsync(new[] { ordered[1] }, deliverAt: relAt);
        var releasedHigh = await customRepo.GetMessageAsync(idHigh);
        releasedHigh!.DeliverAt.Should().Be(relAt);

        // Clear custom_outbox and test >MaxBatchChunkSize (405 messages) across InsertBatch, RenewLease, ReleaseInFlight, MarkAsFailed (with high retry_count & big backoff), MarkAsDispatched
        await _keepAlive.ExecuteAsync("DELETE FROM custom_outbox;");
        var highCapRepo = new SqliteOutboxRepository(
            () => new SqliteConnection(_connectionString),
            Options.Create(new OutboxRuntimeOptions { TableName = "custom_outbox", InstanceId = "chunk-w", MaxBackoffSeconds = 100000, DeleteOnDispatch = true }),
            clock);

        var bulk = Enumerable.Range(0, 405)
            .Select(i => SqliteTestDatabase.CreateMessage(id: Guid.NewGuid(), createdAt: now.AddMilliseconds(i)))
            .ToArray();

        await using (var conn = new SqliteConnection(_connectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await highCapRepo.InsertBatchAsync(bulk, tx.ToOutboxContext());
            await tx.CommitAsync();
        }

        var claimed405 = await highCapRepo.FetchPendingAsync(500);
        claimed405.Should().HaveCount(405);
        (await highCapRepo.RenewLeaseAsync(claimed405, TimeSpan.FromMinutes(1))).Should().Be(405);

        await highCapRepo.ReleaseInFlightAsync(claimed405, deliverAt: null);
        var reclaimed405 = await highCapRepo.FetchPendingAsync(500);
        reclaimed405.Should().HaveCount(405);

        // Set retry_count=15 on row 0 and retry_count=2 on row 1 to test @DeliverMax (2^11 * 10 = 20480s) & @Deliver2 (2^2 * 10 = 40s)
        await _keepAlive.ExecuteAsync("UPDATE custom_outbox SET retry_count = 14 WHERE id = @Id", new { Id = reclaimed405[0].Id.ToString() });
        await _keepAlive.ExecuteAsync("UPDATE custom_outbox SET retry_count = 1 WHERE id = @Id", new { Id = reclaimed405[1].Id.ToString() });
        await highCapRepo.MarkAsFailedAsync(reclaimed405, "bulk-fail", isDeadLetter: false);
        var mMax = await highCapRepo.GetMessageAsync(reclaimed405[0].Id);
        var mTwo = await highCapRepo.GetMessageAsync(reclaimed405[1].Id);
        mMax!.DeliverAt.Should().Be(now.AddSeconds((1L << 11) * 10L));
        mTwo!.DeliverAt.Should().Be(now.AddSeconds((1L << 1) * 10L));

        // Re-fetch after backoff and MarkAsDispatchedAsync all 405
        clock.Advance(TimeSpan.FromSeconds((1L << 11) * 10L + 1));
        var final405 = await highCapRepo.FetchPendingAsync(500);
        final405.Should().HaveCount(405);
        await highCapRepo.MarkAsDispatchedAsync(final405);
        (await highCapRepo.GetPendingCountAsync()).Should().Be(0);
    }

    [Fact]
    public async Task ReadMessagesAsync_FakeReaderHandlesLowercaseAndMissingFencingTokenNullBlobsAndEmptyStrings()
    {
        var rowId = Guid.NewGuid();
        var created = new DateTimeOffset(2026, 10, 6, 8, 0, 0, TimeSpan.Zero);
        var processed = new DateTimeOffset(2026, 10, 6, 9, 0, 0, TimeSpan.Zero);

        // 1. Reader with lowercase "fencing_token", DBNull payload/headers, empty processed_at, non-null Error
        var cols1 = new[] { "Id", "MessageType", "Payload", "CorrelationId", "CausationId", "HeadersJson", "CreatedAt", "ProcessedAt", "DeliverAt", "State", "Error", "RetryCount", "fencing_token" };
        object?[] vals1 = [rowId.ToString(), "evt.fake", DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, created.ToString("O"), "", "", 2L, "some error", 3L, 42L];
        var repoLower = new SqliteOutboxRepository(() => new FakeDbConnection(cols1, vals1));

        var m1 = await repoLower.GetMessageAsync(rowId);
        m1.Should().NotBeNull();
        m1!.FencingToken.Should().Be(42L);
        m1.Payload.ToArray().Should().Equal("{}"u8.ToArray());
        m1.Headers.ToArray().Should().Equal("{}"u8.ToArray());
        m1.ProcessedAt.Should().BeNull();
        m1.DeliverAt.Should().BeNull();
        m1.Error.Should().Be("some error");

        // 2. Reader WITHOUT any fencing token column, non-null payload/headers/ProcessedAt
        var cols2 = new[] { "Id", "MessageType", "Payload", "CorrelationId", "CausationId", "HeadersJson", "CreatedAt", "ProcessedAt", "DeliverAt", "State", "Error", "RetryCount" };
        byte[] pBytes = [1, 2];
        byte[] hBytes = [3, 4];
        object?[] vals2 = [rowId.ToString(), "evt.nofence", pBytes, "c", "ca", hBytes, created.ToString("O"), processed.ToString("O"), DBNull.Value, 1L, DBNull.Value, 0L];
        var repoNoFence = new SqliteOutboxRepository(() => new FakeDbConnection(cols2, vals2));

        var m2 = await repoNoFence.GetMessageAsync(rowId);
        m2.Should().NotBeNull();
        m2!.FencingToken.Should().Be(0L);
        m2.Payload.ToArray().Should().Equal(pBytes);
        m2.Headers.ToArray().Should().Equal(hBytes);
        m2.ProcessedAt.Should().Be(processed);
        m2.Error.Should().BeNull();

        // 3. Reader with HasRows = false returns null WITHOUT calling Read(); FencingToken at ordinal 0 read cleanly
        var repoEmpty = new SqliteOutboxRepository(() => new FakeDbConnection(cols2, vals2, hasRows: false, throwOnRead: true));
        (await repoEmpty.GetMessageAsync(rowId)).Should().BeNull();

        var colsOrd0 = new[] { "FencingToken", "Id", "MessageType", "Payload", "CorrelationId", "CausationId", "HeadersJson", "CreatedAt", "ProcessedAt", "DeliverAt", "State", "Error", "RetryCount" };
        object?[] valsOrd0 = [99L, rowId.ToString(), "evt.ord0", DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, created.ToString("O"), DBNull.Value, DBNull.Value, 1L, DBNull.Value, 0L];
        var repoOrd0 = new SqliteOutboxRepository(() => new FakeDbConnection(colsOrd0, valsOrd0));
        var mOrd0 = await repoOrd0.GetMessageAsync(rowId);
        mOrd0!.FencingToken.Should().Be(99L);

        // 4. Connection-counting & pre-cancelled loop checks + exact 400-batch boundary + CreatedAt ordering + ReclaimLimit=0
        var clock = new FakeTimeProvider(created);
        var openCount = 0;
        var countedRepo = new SqliteOutboxRepository(() =>
        {
            Interlocked.Increment(ref openCount);
            return new SqliteConnection(_connectionString);
        }, Options.Create(new OutboxRuntimeOptions { TableName = "outbox_messages", InstanceId = "worker-explicit", ReclaimBatchLimit = 0, DeleteOnDispatch = false }), clock);

        await using (var initConn = new SqliteConnection(_connectionString))
        {
            await initConn.OpenAsync();
            await _keepAlive.ExecuteAsync("""
                CREATE TABLE IF NOT EXISTS outbox_messages (
                    id TEXT PRIMARY KEY, type TEXT NOT NULL, payload BLOB, correlation_id TEXT, causation_id TEXT,
                    headers_json BLOB, created_at TEXT NOT NULL, updated_at TEXT NOT NULL, processed_at TEXT,
                    deliver_at TEXT, state INTEGER NOT NULL, retry_count INTEGER NOT NULL DEFAULT 0,
                    fencing_token INTEGER NOT NULL DEFAULT 0, owner_id TEXT, error TEXT);
                DELETE FROM outbox_messages;
                """);
            await using var initTx = await initConn.BeginTransactionAsync();

            var earlyHighId = new Guid("ffffffff-ffff-ffff-ffff-ffffffffffff");
            var lateLowId = new Guid("00000000-0000-0000-0000-000000000001");
            await countedRepo.InsertAsync(SqliteTestDatabase.CreateMessage(id: earlyHighId, createdAt: created.AddMinutes(-5)), initTx.ToOutboxContext());
            await countedRepo.InsertAsync(SqliteTestDatabase.CreateMessage(id: lateLowId, createdAt: created), initTx.ToOutboxContext());
            await initTx.CommitAsync();

            openCount = 0;
            await countedRepo.InsertBatchAsync(ReadOnlyMemory<OutboxMessage>.Empty, initTx.ToOutboxContext());
            await countedRepo.MarkAsDispatchedAsync(Array.Empty<OutboxMessage>());
            await countedRepo.MarkAsFailedAsync(Array.Empty<OutboxMessage>(), "e");
            (await countedRepo.RenewLeaseAsync(Array.Empty<OutboxMessage>(), TimeSpan.FromMinutes(1))).Should().Be(0);
            await countedRepo.ReleaseInFlightAsync(Array.Empty<OutboxMessage>());
            (await countedRepo.PurgeDispatchedMessagesAsync(DateTimeOffset.UtcNow, 0)).Should().Be(0);
            openCount.Should().Be(0);

            var sorted = await countedRepo.FetchPendingAsync(10);
            sorted.Select(m => m.Id).Should().Equal(earlyHighId, lateLowId);
            var explicitOwner = await _keepAlive.ExecuteScalarAsync<string>("SELECT owner_id FROM outbox_messages WHERE id = @Id", new { Id = earlyHighId.ToString() });
            explicitOwner.Should().Be("worker-explicit");

            // ReclaimBatchLimit=0 uses Math.Max(1, 0) => 1 to reclaim both stale rows
            await _keepAlive.ExecuteAsync("UPDATE outbox_messages SET updated_at = '2020-01-01T00:00:00.0000000Z'");
            (await countedRepo.ReclaimStaleMessagesAsync(TimeSpan.FromMinutes(1))).Should().BeGreaterThanOrEqualTo(1);

            // Exact 400 batch boundary
            await _keepAlive.ExecuteAsync("DELETE FROM outbox_messages;");
            var exact400 = Enumerable.Range(0, 400).Select(i => SqliteTestDatabase.CreateMessage(id: Guid.NewGuid(), createdAt: created.AddMilliseconds(i))).ToArray();
            await using var tx400 = await initConn.BeginTransactionAsync();
            await countedRepo.InsertBatchAsync(exact400, tx400.ToOutboxContext());
            await tx400.CommitAsync();

            var fetched400 = await countedRepo.FetchPendingAsync(500);
            fetched400.Should().HaveCount(400);
            (await countedRepo.RenewLeaseAsync(fetched400, TimeSpan.FromMinutes(1))).Should().Be(400);
            await countedRepo.ReleaseInFlightAsync(fetched400);
            var refetched400 = await countedRepo.FetchPendingAsync(500);
            await countedRepo.MarkAsFailedAsync(refetched400, "err400", isDeadLetter: true);
            await _keepAlive.ExecuteAsync("UPDATE outbox_messages SET state = 1");
            await countedRepo.MarkAsDispatchedAsync(refetched400);
        }

        // ValidateTransaction messages & pre-cancelled chunk loops
        var nullTxMsgEx = await Assert.ThrowsAsync<InvalidOperationException>(() => countedRepo.InsertAsync(SqliteTestDatabase.CreateMessage(), null!).AsTask());
        nullTxMsgEx.Message.Should().Contain("Active database transaction is required");
        var missingTxEx = await Assert.ThrowsAsync<InvalidOperationException>(() => countedRepo.InsertAsync(SqliteTestDatabase.CreateMessage(), new CustomTxContext(new FakeDbConnection(cols2, vals2), null!)).AsTask());
        missingTxEx.Message.Should().Contain("Active database transaction is required");

        var fakeConn = new FakeDbConnection(cols2, vals2);
        var fakeTx = new FakeDbTransaction(fakeConn);
        var fakeRepo = new SqliteOutboxRepository(() => fakeConn);
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        var one = new[] { SqliteTestDatabase.CreateMessage() };
        await Assert.ThrowsAsync<OperationCanceledException>(() => fakeRepo.InsertBatchAsync(one, new CustomTxContext(fakeConn, fakeTx), cts.Token).AsTask());
        await Assert.ThrowsAsync<OperationCanceledException>(() => fakeRepo.MarkAsDispatchedAsync(one, cts.Token).AsTask());
        await Assert.ThrowsAsync<OperationCanceledException>(() => fakeRepo.MarkAsFailedAsync(one, "e", false, cts.Token).AsTask());
        await Assert.ThrowsAsync<OperationCanceledException>(() => fakeRepo.RenewLeaseAsync(one, TimeSpan.FromMinutes(1), cts.Token).AsTask());
        await Assert.ThrowsAsync<OperationCanceledException>(() => fakeRepo.ReleaseInFlightAsync(one, null, cts.Token).AsTask());
    }

    private sealed class FakeDbTransaction(DbConnection conn) : DbTransaction
    {
        public override IsolationLevel IsolationLevel => IsolationLevel.ReadCommitted;
        protected override DbConnection? DbConnection => conn;
        public override void Commit() { }
        public override void Rollback() { }
    }

    private sealed class CustomTxContext(object conn, object tx) : IOutboxTransactionContext
    {
        public object Connection { get; } = conn;
        public object Transaction { get; } = tx;
    }

    private sealed class FakeDbConnection(string[] cols, object?[] vals, bool hasRows = true, bool throwOnRead = false) : DbConnection
    {
        [AllowNull]
        public override string ConnectionString { get; set; } = string.Empty;
        public override string Database => "fake";
        public override string DataSource => "fake";
        public override string ServerVersion => "1.0";
        public override ConnectionState State => ConnectionState.Open;
        public override void ChangeDatabase(string databaseName) { }
        public override void Close() { }
        public override void Open() { }
        public override Task OpenAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => throw new NotSupportedException();
        protected override DbCommand CreateDbCommand() => new FakeDbCommand(cols, vals, hasRows, throwOnRead);
    }

    private sealed class FakeDbCommand(string[] cols, object?[] vals, bool hasRows, bool throwOnRead) : DbCommand
    {
        private readonly FakeParamCollection _params = new();
        [AllowNull]
        public override string CommandText { get; set; } = string.Empty;
        public override int CommandTimeout { get; set; }
        public override CommandType CommandType { get; set; }
        public override bool DesignTimeVisible { get; set; }
        public override UpdateRowSource UpdatedRowSource { get; set; }
        protected override DbConnection? DbConnection { get; set; }
        protected override DbParameterCollection DbParameterCollection => _params;
        protected override DbTransaction? DbTransaction { get; set; }
        public override void Cancel() { }
        public override int ExecuteNonQuery() => 0;
        public override object? ExecuteScalar() => 0;
        public override void Prepare() { }
        protected override DbParameter CreateDbParameter() => new SqliteParameter();
        protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior) => new FakeDbReader(cols, vals, hasRows, throwOnRead);
    }

    private sealed class FakeParamCollection : DbParameterCollection
    {
        private readonly List<object> _items = new();
        public override int Count => _items.Count;
        public override object SyncRoot => _items;
        public override int Add(object value) { _items.Add(value); return _items.Count - 1; }
        public override void AddRange(Array values) { foreach (var v in values) _items.Add(v!); }
        public override void Clear() => _items.Clear();
        public override bool Contains(object value) => _items.Contains(value);
        public override bool Contains(string value) => false;
        public override void CopyTo(Array array, int index) => throw new NotSupportedException();
        public override System.Collections.IEnumerator GetEnumerator() => _items.GetEnumerator();
        protected override DbParameter GetParameter(int index) => (DbParameter)_items[index];
        protected override DbParameter GetParameter(string parameterName) => throw new NotSupportedException();
        public override int IndexOf(object value) => _items.IndexOf(value);
        public override int IndexOf(string parameterName) => -1;
        public override void Insert(int index, object value) => _items.Insert(index, value);
        public override void Remove(object value) => _items.Remove(value);
        public override void RemoveAt(int index) => _items.RemoveAt(index);
        public override void RemoveAt(string parameterName) { }
        protected override void SetParameter(int index, DbParameter value) => _items[index] = value;
        protected override void SetParameter(string parameterName, DbParameter value) { }
    }

    private sealed class FakeDbReader(string[] cols, object?[] vals, bool hasRows, bool throwOnRead) : DbDataReader
    {
        private int _reads;
        public override int FieldCount => cols.Length;
        public override bool HasRows => hasRows;
        public override bool IsClosed => false;
        public override int RecordsAffected => 0;
        public override int Depth => 0;
        public override object this[int ordinal] => vals[ordinal]!;
        public override object this[string name] => vals[GetOrdinal(name)]!;
        public override bool Read() => throwOnRead ? throw new InvalidOperationException("Should not read when HasRows is false.") : hasRows && _reads++ == 0;
        public override Task<bool> ReadAsync(CancellationToken cancellationToken) => Task.FromResult(Read());
        public override int GetOrdinal(string name)
        {
            for (int i = 0; i < cols.Length; i++)
            {
                if (string.Equals(cols[i], name, StringComparison.OrdinalIgnoreCase))
                {
                    return i;
                }
            }
            throw new ArgumentOutOfRangeException(nameof(name), name);
        }
        public override string GetName(int ordinal) => cols[ordinal];
        public override bool IsDBNull(int ordinal) => vals[ordinal] is null or DBNull;
        public override object GetValue(int ordinal) => vals[ordinal]!;
        public override string GetString(int ordinal) => (string)vals[ordinal]!;
        public override long GetInt64(int ordinal) => (long)vals[ordinal]!;
        public override int GetInt32(int ordinal) => Convert.ToInt32(vals[ordinal]);
        public override T GetFieldValue<T>(int ordinal) => (T)vals[ordinal]!;
        public override bool GetBoolean(int ordinal) => (bool)vals[ordinal]!;
        public override byte GetByte(int ordinal) => (byte)vals[ordinal]!;
        public override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length) => 0;
        public override char GetChar(int ordinal) => (char)vals[ordinal]!;
        public override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length) => 0;
        public override string GetDataTypeName(int ordinal) => vals[ordinal]?.GetType().Name ?? "object";
        public override DateTime GetDateTime(int ordinal) => (DateTime)vals[ordinal]!;
        public override decimal GetDecimal(int ordinal) => (decimal)vals[ordinal]!;
        public override double GetDouble(int ordinal) => (double)vals[ordinal]!;
        public override Type GetFieldType(int ordinal) => vals[ordinal]?.GetType() ?? typeof(object);
        public override float GetFloat(int ordinal) => (float)vals[ordinal]!;
        public override Guid GetGuid(int ordinal) => Guid.Parse((string)vals[ordinal]!);
        public override short GetInt16(int ordinal) => (short)vals[ordinal]!;
        public override int GetValues(object[] values) => 0;
        public override bool NextResult() => false;
        public override System.Collections.IEnumerator GetEnumerator() => throw new NotSupportedException();
    }
}
