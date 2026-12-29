// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Outbox.Storage.SqlServer;

/// <summary>
/// Provides a SQL Server implementation of <see cref="IOutboxRepository"/>.
/// Uses <c>WITH (UPDLOCK, ROWLOCK, READPAST)</c> for concurrent polling.
/// </summary>
/// <remarks>
/// Concurrency semantics:
/// <list type="bullet">
/// <item><description><c>READPAST</c> + <c>UPDLOCK</c> + <c>ROWLOCK</c> is the SQL Server equivalent of PostgreSQL's <c>FOR UPDATE SKIP LOCKED</c> when the isolation level is <c>READ COMMITTED</c> or <c>REPEATABLE READ</c>.</description></item>
/// <item><description>Under <c>SERIALIZABLE</c> isolation, <c>READPAST</c> has no effect (no rows are skipped).</description></item>
/// <item><description>Production use requires <c>READ COMMITTED</c> isolation.</description></item>
/// </list>
/// </remarks>
public sealed partial class SqlServerOutboxRepository : IOutboxRepository
{
    private const int MaxBatchChunkSize = 500;

    private readonly Func<IDbConnection> _connectionFactory;
    private readonly OutboxRuntimeOptions _options;
    private readonly bool _allowAbstractDbTypes;
    private readonly Func<DbConnection, DbTransaction?, IDataReader, CancellationToken, Task>? _bulkCopyHandler;

    private readonly string _insertSql;
    private readonly string _fetchPendingSql;
    private readonly string _getMessageSql;
    private readonly string _getMessageWithCreatedAtSql;
    private readonly string _markDispatchedSql;
    private readonly string _markFailedSql;
    private readonly string _renewLeaseSql;
    private readonly string _releaseInFlightSql;
    private readonly string _reclaimSql;
    private readonly string _countSql;
    private readonly string _purgeDispatchedSql;
    private readonly string _destinationTableName;
    private readonly Guid _instanceId;

    /// <summary>
    /// Initializes a new instance of the <see cref="SqlServerOutboxRepository"/> class.
    /// </summary>
    /// <param name="connectionFactory">The factory that creates SQL Server connections.</param>
    /// <param name="options">The runtime options containing thresholds and configurations.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connectionFactory"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The configured schema or table name contains invalid characters.</exception>
    public SqlServerOutboxRepository(Func<IDbConnection> connectionFactory, IOptions<OutboxRuntimeOptions>? options = null)
        : this(connectionFactory, options, allowAbstractDbTypes: false, bulkCopyHandler: null)
    {
    }

    internal static SqlServerOutboxRepository CreateForTesting(
        Func<IDbConnection> connectionFactory,
        IOptions<OutboxRuntimeOptions>? options = null,
        Func<DbConnection, DbTransaction?, IDataReader, CancellationToken, Task>? bulkCopyHandler = null) =>
        new(connectionFactory, options, allowAbstractDbTypes: true, bulkCopyHandler);

    private SqlServerOutboxRepository(
        Func<IDbConnection> connectionFactory,
        IOptions<OutboxRuntimeOptions>? options,
        bool allowAbstractDbTypes,
        Func<DbConnection, DbTransaction?, IDataReader, CancellationToken, Task>? bulkCopyHandler)
    {
        _connectionFactory = connectionFactory ?? throw new ArgumentNullException(nameof(connectionFactory));
        _options = options?.Value ?? new OutboxRuntimeOptions();
        _allowAbstractDbTypes = allowAbstractDbTypes;
        _bulkCopyHandler = bulkCopyHandler;

        var schema = _options.SchemaName;
        var table = _options.TableName;

        if (string.IsNullOrEmpty(schema) || !SafeIdentifierRegex().IsMatch(schema))
        {
            throw new ArgumentException("Schema name contains invalid characters.", nameof(options));
        }

        if (string.IsNullOrEmpty(table) || !SafeIdentifierRegex().IsMatch(table))
        {
            throw new ArgumentException("Table name contains invalid characters.", nameof(options));
        }

        var fullTableName = $"[{schema}].[{table}]";
        _destinationTableName = fullTableName;

        _instanceId = string.IsNullOrWhiteSpace(_options.InstanceId)
            ? Guid.NewGuid()
            : Guid.TryParse(_options.InstanceId, out var parsed)
                ? parsed
                : new Guid(SHA256.HashData(Encoding.UTF8.GetBytes(_options.InstanceId)).AsSpan(0, 16));

        _insertSql = $@"
        INSERT INTO {fullTableName} (id, type, payload, correlation_id, causation_id, headers_json, state, created_at, updated_at, deliver_at, retry_count, fencing_token)
        SELECT @Id, @MessageType, @Payload, @CorrelationId, @CausationId, @HeadersJson, 0, @CreatedAt, @CreatedAt, @DeliverAt, 0, 0
        WHERE NOT EXISTS (SELECT 1 FROM {fullTableName} WITH (UPDLOCK, HOLDLOCK) WHERE id = @Id);";

        _fetchPendingSql = $@"
        WITH batch AS (
            SELECT TOP (@BatchSize) id, created_at
            FROM {fullTableName} WITH (UPDLOCK, ROWLOCK, READPAST)
            WHERE state IN (0, 3)
              AND (deliver_at IS NULL OR deliver_at <= SYSDATETIMEOFFSET())
              AND created_at >= DATEADD(SECOND, -@MaxAgeSeconds, SYSDATETIMEOFFSET())
            ORDER BY created_at ASC, id ASC
        )
        UPDATE m
        SET    m.state         = 1,
               m.updated_at    = SYSDATETIMEOFFSET(),
               m.owner_id      = @OwnerId,
               m.fencing_token = m.fencing_token + 1
        OUTPUT inserted.id             AS Id,
               inserted.type           AS MessageType,
               inserted.payload        AS Payload,
               inserted.correlation_id AS CorrelationId,
               inserted.causation_id   AS CausationId,
               inserted.headers_json   AS HeadersJson,
               inserted.created_at     AS CreatedAt,
               inserted.processed_at   AS ProcessedAt,
               inserted.deliver_at     AS DeliverAt,
               inserted.state          AS State,
               inserted.error          AS Error,
               inserted.retry_count    AS RetryCount,
               inserted.fencing_token  AS FencingToken
        FROM   {fullTableName} m
        INNER JOIN batch b ON m.id = b.id AND m.created_at = b.created_at;";

        _getMessageSql = $@"
        SELECT TOP (1)
               id             AS Id,
               type           AS MessageType,
               payload        AS Payload,
               correlation_id AS CorrelationId,
               causation_id   AS CausationId,
               headers_json   AS HeadersJson,
               created_at     AS CreatedAt,
               processed_at   AS ProcessedAt,
               deliver_at     AS DeliverAt,
               state          AS State,
               error          AS Error,
               retry_count    AS RetryCount,
               fencing_token  AS FencingToken
        FROM   {fullTableName}
        WHERE  id = @Id;";

        _getMessageWithCreatedAtSql = $@"
        SELECT TOP (1)
               id             AS Id,
               type           AS MessageType,
               payload        AS Payload,
               correlation_id AS CorrelationId,
               causation_id   AS CausationId,
               headers_json   AS HeadersJson,
               created_at     AS CreatedAt,
               processed_at   AS ProcessedAt,
               deliver_at     AS DeliverAt,
               state          AS State,
               error          AS Error,
               retry_count    AS RetryCount,
               fencing_token  AS FencingToken
        FROM   {fullTableName}
        WHERE  id = @Id AND created_at = @CreatedAt;";

        _markDispatchedSql = _options.DeleteOnDispatch
            ? $@"
        DELETE m
        FROM {fullTableName} m
        INNER JOIN (SELECT DISTINCT Id, CreatedAt, FencingToken FROM (VALUES {{0}}) AS v(Id, CreatedAt, FencingToken)) AS k
            ON m.id = k.Id AND m.created_at = k.CreatedAt
        WHERE m.state = 1
          AND (m.owner_id = @OwnerId OR m.owner_id IS NULL)
          AND (k.FencingToken = 0 OR m.fencing_token = k.FencingToken);"
            : $@"
        UPDATE m
        SET    m.state        = 2,
               m.processed_at = SYSDATETIMEOFFSET(),
               m.updated_at   = SYSDATETIMEOFFSET(),
               m.owner_id     = NULL
        FROM {fullTableName} m
        INNER JOIN (SELECT DISTINCT Id, CreatedAt, FencingToken FROM (VALUES {{0}}) AS v(Id, CreatedAt, FencingToken)) AS k
            ON m.id = k.Id AND m.created_at = k.CreatedAt
        WHERE  m.state = 1
          AND  (m.owner_id = @OwnerId OR m.owner_id IS NULL)
          AND  (k.FencingToken = 0 OR m.fencing_token = k.FencingToken);";

        _markFailedSql = $@"
        UPDATE m
        SET    m.state       = @State,
               m.error       = @Error,
               m.updated_at  = SYSDATETIMEOFFSET(),
               m.retry_count = m.retry_count + 1,
               m.owner_id    = NULL,
               m.deliver_at  = CASE
                   WHEN @State = 3 THEN DATEADD(SECOND,
                       CASE
                           WHEN POWER(2, CASE WHEN m.retry_count > 11 THEN 11 ELSE m.retry_count END) * 10 > @MaxBackoffSeconds
                               THEN @MaxBackoffSeconds
                           ELSE POWER(2, CASE WHEN m.retry_count > 11 THEN 11 ELSE m.retry_count END) * 10
                       END,
                       SYSDATETIMEOFFSET())
                   ELSE m.deliver_at
               END
        FROM {fullTableName} m
        INNER JOIN (SELECT DISTINCT Id, CreatedAt, FencingToken FROM (VALUES {{0}}) AS v(Id, CreatedAt, FencingToken)) AS k
            ON m.id = k.Id AND m.created_at = k.CreatedAt
        WHERE  m.state = 1
          AND  (m.owner_id = @OwnerId OR m.owner_id IS NULL)
          AND  (k.FencingToken = 0 OR m.fencing_token = k.FencingToken);";

        _renewLeaseSql = $@"
        UPDATE m
        SET    m.updated_at = SYSDATETIMEOFFSET()
        FROM {fullTableName} m
        INNER JOIN (SELECT DISTINCT Id, CreatedAt, FencingToken FROM (VALUES {{0}}) AS v(Id, CreatedAt, FencingToken)) AS k
            ON m.id = k.Id AND m.created_at = k.CreatedAt
        WHERE  m.state = 1
          AND  (m.owner_id = @OwnerId OR m.owner_id IS NULL)
          AND  (k.FencingToken = 0 OR m.fencing_token = k.FencingToken);";

        _releaseInFlightSql = $@"
        UPDATE m
        SET    m.state      = 0,
               m.updated_at = SYSDATETIMEOFFSET(),
               m.owner_id   = NULL,
               m.deliver_at = COALESCE(@DeliverAt, m.deliver_at)
        FROM {fullTableName} m
        INNER JOIN (SELECT DISTINCT Id, CreatedAt, FencingToken FROM (VALUES {{0}}) AS v(Id, CreatedAt, FencingToken)) AS k
            ON m.id = k.Id AND m.created_at = k.CreatedAt
        WHERE  m.state = 1
          AND  (m.owner_id = @OwnerId OR m.owner_id IS NULL)
          AND  (k.FencingToken = 0 OR m.fencing_token = k.FencingToken);";

        _reclaimSql = $@"
            WITH stale AS (
                SELECT TOP (@ReclaimLimit) id, created_at
                FROM {fullTableName} WITH (UPDLOCK, ROWLOCK, READPAST)
                WHERE state = 1
                  AND updated_at < DATEADD(SECOND, -@StaleSeconds, SYSDATETIMEOFFSET())
                ORDER BY updated_at ASC
            )
            UPDATE m
            SET m.state = CASE WHEN m.retry_count + 1 >= @MaxRetryCount THEN 4 ELSE 0 END,
                m.updated_at = SYSDATETIMEOFFSET(),
                m.owner_id = NULL,
                m.retry_count = m.retry_count + 1,
                m.error = CASE WHEN m.retry_count + 1 >= @MaxRetryCount THEN 'Dead-lettered: Maximum retry limit exceeded during lease reclamation' ELSE m.error END
            FROM {fullTableName} m
            INNER JOIN stale s ON m.id = s.id AND m.created_at = s.created_at;
            SELECT @@ROWCOUNT;";

        _countSql = $"SELECT COUNT_BIG(*) FROM {fullTableName} WHERE state IN (0, 3);";

        _purgeDispatchedSql = $@"
            DELETE TOP (@BatchSize) FROM {fullTableName}
            WHERE state = 2
              AND (processed_at < @Cutoff OR (processed_at IS NULL AND updated_at < @Cutoff));";
    }

    /// <inheritdoc/>
    public async ValueTask InsertAsync(OutboxMessage record, IOutboxTransactionContext transaction, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(record);
        var (conn, sqlTx) = ValidateTransaction(transaction);

        await using var cmd = CreateCommand(_insertSql, conn, sqlTx);
        cmd.Parameters.Add(new SqlParameter("@Id", SqlDbType.UniqueIdentifier) { Value = record.Id });
        cmd.Parameters.Add(new SqlParameter("@MessageType", SqlDbType.NVarChar, 255) { Value = record.MessageType });
        cmd.Parameters.Add(new SqlParameter("@Payload", SqlDbType.VarBinary, -1) { Value = record.Payload.ToArray() });
        cmd.Parameters.Add(new SqlParameter("@CorrelationId", SqlDbType.NVarChar, 255) { Value = (object?)record.CorrelationId ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@CausationId", SqlDbType.NVarChar, 255) { Value = (object?)record.CausationId ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@HeadersJson", SqlDbType.VarBinary, -1) { Value = record.Headers.ToArray() });
        cmd.Parameters.Add(new SqlParameter("@CreatedAt", SqlDbType.DateTimeOffset) { Value = record.CreatedAt });
        cmd.Parameters.Add(new SqlParameter("@DeliverAt", SqlDbType.DateTimeOffset) { Value = (object?)record.DeliverAt ?? DBNull.Value });

        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<OutboxMessage>> FetchPendingAsync(int batchSize, CancellationToken cancellationToken = default)
    {
        await using var conn = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);

        int maxAgeSeconds = (int)Math.Clamp((long)_options.MaxMessageAge.TotalSeconds, 1L, 1_000_000_000L);

        await using var cmd = CreateCommand(_fetchPendingSql, conn, tx: null);
        cmd.Parameters.Add(new SqlParameter("@BatchSize", SqlDbType.Int) { Value = batchSize });
        cmd.Parameters.Add(new SqlParameter("@OwnerId", SqlDbType.UniqueIdentifier) { Value = _instanceId });
        cmd.Parameters.Add(new SqlParameter("@MaxAgeSeconds", SqlDbType.Int) { Value = maxAgeSeconds });

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        var result = await ReadMessagesAsync(reader, Math.Max(1, batchSize), cancellationToken).ConfigureAwait(false);

        if (result.Count > 1)
        {
            result.Sort(static (a, b) =>
            {
                var cmp = a.CreatedAt.CompareTo(b.CreatedAt);
                return cmp != 0 ? cmp : a.Id.CompareTo(b.Id);
            });
        }

        return result;
    }

    /// <inheritdoc/>
    public async ValueTask<OutboxMessage?> GetMessageAsync(Guid id, CancellationToken cancellationToken = default) =>
        await GetMessageCoreAsync(id, createdAtHint: null, cancellationToken).ConfigureAwait(false);

    /// <inheritdoc/>
    public async ValueTask<OutboxMessage?> GetMessageAsync(Guid id, DateTimeOffset? createdAtHint, CancellationToken cancellationToken = default) =>
        await GetMessageCoreAsync(id, createdAtHint, cancellationToken).ConfigureAwait(false);

    /// <inheritdoc/>
    public async ValueTask InsertBatchAsync(ReadOnlyMemory<OutboxMessage> records, IOutboxTransactionContext transaction, CancellationToken cancellationToken = default)
    {
        if (records.IsEmpty)
        {
            return;
        }

        var (conn, sqlTx) = ValidateTransaction(transaction);

        using var reader = new OutboxMessageDataReader(records);
        if (_bulkCopyHandler is not null)
        {
            await _bulkCopyHandler(conn, sqlTx, reader, cancellationToken).ConfigureAwait(false);
            return;
        }

        if (conn is not SqlConnection sqlConn || sqlTx is not SqlTransaction sqlTransaction)
        {
            throw new InvalidOperationException("SqlBulkCopy requires a SqlConnection and SqlTransaction.");
        }

        using var bulkCopy = new SqlBulkCopy(sqlConn, SqlBulkCopyOptions.Default, sqlTransaction);
        ConfigureBulkCopy(bulkCopy, _destinationTableName);

        await bulkCopy.WriteToServerAsync(reader, cancellationToken).ConfigureAwait(false);
    }

    internal static void ConfigureBulkCopy(SqlBulkCopy bulkCopy, string destinationTableName)
    {
        bulkCopy.DestinationTableName = destinationTableName;
        bulkCopy.ColumnMappings.Add("id", "id");
        bulkCopy.ColumnMappings.Add("type", "type");
        bulkCopy.ColumnMappings.Add("payload", "payload");
        bulkCopy.ColumnMappings.Add("correlation_id", "correlation_id");
        bulkCopy.ColumnMappings.Add("causation_id", "causation_id");
        bulkCopy.ColumnMappings.Add("headers_json", "headers_json");
        bulkCopy.ColumnMappings.Add("state", "state");
        bulkCopy.ColumnMappings.Add("created_at", "created_at");
        bulkCopy.ColumnMappings.Add("updated_at", "updated_at");
        bulkCopy.ColumnMappings.Add("deliver_at", "deliver_at");
        bulkCopy.ColumnMappings.Add("fencing_token", "fencing_token");
    }

    /// <inheritdoc/>
    public async ValueTask MarkAsDispatchedAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        await using var conn = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);

        for (int offset = 0; offset < messages.Count; offset += MaxBatchChunkSize)
        {
            cancellationToken.ThrowIfCancellationRequested();
            int chunkLength = Math.Min(MaxBatchChunkSize, messages.Count - offset);

            await using var cmd = conn.CreateCommand();
            var valuesClause = BindKeyValuesParameters(cmd, messages, offset, chunkLength);
            cmd.CommandText = _markDispatchedSql.Replace("{0}", valuesClause, StringComparison.Ordinal);
            cmd.Parameters.Add(new SqlParameter("@OwnerId", SqlDbType.UniqueIdentifier) { Value = _instanceId });

            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc/>
    public async ValueTask MarkAsFailedAsync(IReadOnlyList<OutboxMessage> messages, string error, bool isDeadLetter = false, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        await using var conn = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);

        for (int offset = 0; offset < messages.Count; offset += MaxBatchChunkSize)
        {
            cancellationToken.ThrowIfCancellationRequested();
            int chunkLength = Math.Min(MaxBatchChunkSize, messages.Count - offset);

            await using var cmd = conn.CreateCommand();
            var valuesClause = BindKeyValuesParameters(cmd, messages, offset, chunkLength);
            cmd.CommandText = _markFailedSql.Replace("{0}", valuesClause, StringComparison.Ordinal);
            cmd.Parameters.Add(new SqlParameter("@State", SqlDbType.Int) { Value = isDeadLetter ? 4 : 3 });
            cmd.Parameters.Add(new SqlParameter("@Error", SqlDbType.NVarChar, -1) { Value = (object?)error ?? DBNull.Value });
            cmd.Parameters.Add(new SqlParameter("@MaxBackoffSeconds", SqlDbType.Int) { Value = Math.Max(1, _options.MaxBackoffSeconds) });
            cmd.Parameters.Add(new SqlParameter("@OwnerId", SqlDbType.UniqueIdentifier) { Value = _instanceId });

            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<int> RenewLeaseAsync(
        IReadOnlyList<OutboxMessage> messages,
        TimeSpan leaseExtension,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (leaseExtension <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(leaseExtension), leaseExtension, "Lease extension must be greater than TimeSpan.Zero.");
        }

        if (messages.Count == 0)
        {
            return 0;
        }

        await using var conn = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);

        int renewed = 0;
        for (int offset = 0; offset < messages.Count; offset += MaxBatchChunkSize)
        {
            cancellationToken.ThrowIfCancellationRequested();
            int chunkLength = Math.Min(MaxBatchChunkSize, messages.Count - offset);

            await using var cmd = conn.CreateCommand();
            var valuesClause = BindKeyValuesParameters(cmd, messages, offset, chunkLength);
            cmd.CommandText = _renewLeaseSql.Replace("{0}", valuesClause, StringComparison.Ordinal);
            cmd.Parameters.Add(new SqlParameter("@OwnerId", SqlDbType.UniqueIdentifier) { Value = _instanceId });

            renewed += await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        return renewed;
    }

    /// <inheritdoc/>
    public async ValueTask ReleaseInFlightAsync(
        IReadOnlyList<OutboxMessage> messages,
        DateTimeOffset? deliverAt = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        await using var conn = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);

        for (int offset = 0; offset < messages.Count; offset += MaxBatchChunkSize)
        {
            cancellationToken.ThrowIfCancellationRequested();
            int chunkLength = Math.Min(MaxBatchChunkSize, messages.Count - offset);

            await using var cmd = conn.CreateCommand();
            var valuesClause = BindKeyValuesParameters(cmd, messages, offset, chunkLength);
            cmd.CommandText = _releaseInFlightSql.Replace("{0}", valuesClause, StringComparison.Ordinal);
            cmd.Parameters.Add(new SqlParameter("@DeliverAt", SqlDbType.DateTimeOffset) { Value = (object?)deliverAt ?? DBNull.Value });
            cmd.Parameters.Add(new SqlParameter("@OwnerId", SqlDbType.UniqueIdentifier) { Value = _instanceId });

            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<int> ReclaimStaleMessagesAsync(
        TimeSpan staleTimeout,
        CancellationToken cancellationToken = default)
    {
        await using var conn = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);

        await using var cmd = CreateCommand(_reclaimSql, conn, tx: null);
        cmd.Parameters.Add(new SqlParameter("@StaleSeconds", SqlDbType.Int) { Value = Math.Max(0, (int)staleTimeout.TotalSeconds) });
        cmd.Parameters.Add(new SqlParameter("@MaxRetryCount", SqlDbType.Int) { Value = _options.MaxRetryCount });
        cmd.Parameters.Add(new SqlParameter("@ReclaimLimit", SqlDbType.Int) { Value = Math.Max(1, _options.ReclaimBatchLimit) });

        var result = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return Convert.ToInt32(result, CultureInfo.InvariantCulture);
    }

    /// <inheritdoc/>
    public async ValueTask<long> GetPendingCountAsync(CancellationToken cancellationToken = default)
    {
        await using var conn = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);

        await using var cmd = CreateCommand(_countSql, conn, tx: null);
        var result = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return Convert.ToInt64(result, CultureInfo.InvariantCulture);
    }

    /// <inheritdoc/>
    public async ValueTask<int> PurgeDispatchedMessagesAsync(
        DateTimeOffset cutoff,
        int batchSize = 1000,
        CancellationToken cancellationToken = default)
    {
        if (batchSize <= 0)
        {
            return 0;
        }

        var conn = CreateConnection();
        bool closeConn = false;
        if (conn.State != ConnectionState.Open)
        {
            closeConn = true;
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        }

        try
        {
            await using var cmd = CreateCommand(_purgeDispatchedSql, conn, tx: null);
            cmd.Parameters.Add(new SqlParameter("@Cutoff", SqlDbType.DateTimeOffset) { Value = cutoff });
            cmd.Parameters.Add(new SqlParameter("@BatchSize", SqlDbType.Int) { Value = batchSize });

            return await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            if (closeConn)
            {
                await conn.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private async ValueTask<OutboxMessage?> GetMessageCoreAsync(Guid id, DateTimeOffset? createdAtHint, CancellationToken cancellationToken)
    {
        await using var conn = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);

        var sql = createdAtHint.HasValue ? _getMessageWithCreatedAtSql : _getMessageSql;
        await using var cmd = CreateCommand(sql, conn, tx: null);
        cmd.Parameters.Add(new SqlParameter("@Id", SqlDbType.UniqueIdentifier) { Value = id });
        if (createdAtHint.HasValue)
        {
            cmd.Parameters.Add(new SqlParameter("@CreatedAt", SqlDbType.DateTimeOffset) { Value = createdAtHint.Value });
        }

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        var result = await ReadMessagesAsync(reader, 1, cancellationToken).ConfigureAwait(false);
        return result.Count > 0 ? result[0] : null;
    }

    private DbConnection CreateConnection()
    {
        var raw = _connectionFactory();
        if (raw is not DbConnection dbConn || (!_allowAbstractDbTypes && raw is not SqlConnection))
        {
            throw new InvalidOperationException("Connection is not SqlConnection.");
        }

        return dbConn;
    }

    private async ValueTask<DbConnection> OpenConnectionAsync(CancellationToken cancellationToken)
    {
        var conn = CreateConnection();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        return conn;
    }

    private static DbCommand CreateCommand(string sql, DbConnection conn, DbTransaction? tx)
    {
        var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        if (tx is not null)
        {
            cmd.Transaction = tx;
        }

        return cmd;
    }

    private (DbConnection Connection, DbTransaction Transaction) ValidateTransaction(IOutboxTransactionContext transaction)
    {
        if (transaction is null)
        {
            throw new InvalidOperationException("Active database transaction is required.");
        }

        var conn = transaction.Connection as DbConnection;
        if (conn is null || (!_allowAbstractDbTypes && conn is not SqlConnection))
        {
            throw new InvalidOperationException("Transaction connection is not a SqlConnection.");
        }

        var sqlTx = transaction.Transaction as DbTransaction;
        if (sqlTx is null || (!_allowAbstractDbTypes && sqlTx is not SqlTransaction))
        {
            throw new InvalidOperationException("Active SqlTransaction is required.");
        }

        if (sqlTx.Connection is not null && !ReferenceEquals(sqlTx.Connection, conn))
        {
            throw new InvalidOperationException("Transaction does not belong to the provided SqlConnection.");
        }

        return (conn, sqlTx);
    }

    private static async Task<List<OutboxMessage>> ReadMessagesAsync(DbDataReader reader, int capacity, CancellationToken cancellationToken)
    {
        var result = new List<OutboxMessage>(capacity);
        if (!reader.HasRows)
        {
            return result;
        }

        var idOrd = reader.GetOrdinal("Id");
        var messageTypeOrd = reader.GetOrdinal("MessageType");
        var payloadOrd = reader.GetOrdinal("Payload");
        var correlationIdOrd = reader.GetOrdinal("CorrelationId");
        var causationIdOrd = reader.GetOrdinal("CausationId");
        var headersJsonOrd = reader.GetOrdinal("HeadersJson");
        var createdAtOrd = reader.GetOrdinal("CreatedAt");
        var processedAtOrd = reader.GetOrdinal("ProcessedAt");
        var deliverAtOrd = reader.GetOrdinal("DeliverAt");
        var stateOrd = reader.GetOrdinal("State");
        var errorOrd = reader.GetOrdinal("Error");
        var retryCountOrd = reader.GetOrdinal("RetryCount");
        var fencingTokenOrd = TryGetOrdinal(reader, "FencingToken");
        if (fencingTokenOrd < 0)
        {
            fencingTokenOrd = TryGetOrdinal(reader, "fencing_token");
        }

        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            var rawState = Convert.ToInt32(reader.GetValue(stateOrd), CultureInfo.InvariantCulture);
            var state = (OutboxMessageStatus)rawState;
            var fencingToken = fencingTokenOrd >= 0 && !reader.IsDBNull(fencingTokenOrd)
                ? Convert.ToInt64(reader.GetValue(fencingTokenOrd), CultureInfo.InvariantCulture)
                : 0L;

            result.Add(new OutboxMessage(
                Id: reader.GetGuid(idOrd),
                MessageType: reader.GetString(messageTypeOrd),
                Payload: reader.IsDBNull(payloadOrd) ? "{}"u8.ToArray() : reader.GetFieldValue<byte[]>(payloadOrd),
                CorrelationId: reader.IsDBNull(correlationIdOrd) ? null : reader.GetString(correlationIdOrd),
                CausationId: reader.IsDBNull(causationIdOrd) ? null : reader.GetString(causationIdOrd),
                Headers: reader.IsDBNull(headersJsonOrd) ? "{}"u8.ToArray() : reader.GetFieldValue<byte[]>(headersJsonOrd),
                CreatedAt: reader.GetFieldValue<DateTimeOffset>(createdAtOrd),
                ProcessedAt: reader.IsDBNull(processedAtOrd) ? null : reader.GetFieldValue<DateTimeOffset>(processedAtOrd),
                DeliverAt: reader.IsDBNull(deliverAtOrd) ? null : reader.GetFieldValue<DateTimeOffset>(deliverAtOrd),
                Status: state,
                RetryCount: reader.GetInt32(retryCountOrd),
                Error: reader.IsDBNull(errorOrd) ? null : reader.GetString(errorOrd))
            {
                FencingToken = fencingToken
            });
        }

        return result;
    }

    private static int TryGetOrdinal(DbDataReader reader, string columnName)
    {
        int count = reader.FieldCount;
        for (int i = 0; i < count; i++)
        {
            if (string.Equals(reader.GetName(i), columnName, StringComparison.OrdinalIgnoreCase))
            {
                return i;
            }
        }

        return -1;
    }

    private static string BindKeyValuesParameters(
        DbCommand cmd,
        IReadOnlyList<OutboxMessage> messages,
        int offset,
        int chunkLength)
    {
        var sb = new StringBuilder(chunkLength * 40);
        for (int i = 0; i < chunkLength; i++)
        {
            if (i > 0)
            {
                sb.Append(',');
            }

            var msg = messages[offset + i];
            sb.Append(CultureInfo.InvariantCulture, $"(@Id{i},@CreatedAt{i},@Fence{i})");
            cmd.Parameters.Add(new SqlParameter($"@Id{i}", SqlDbType.UniqueIdentifier) { Value = msg.Id });
            cmd.Parameters.Add(new SqlParameter($"@CreatedAt{i}", SqlDbType.DateTimeOffset) { Value = msg.CreatedAt });
            cmd.Parameters.Add(new SqlParameter($"@Fence{i}", SqlDbType.BigInt) { Value = msg.FencingToken });
        }

        return sb.ToString();
    }

    [GeneratedRegex("^[a-zA-Z0-9_]+$", RegexOptions.None, 1000)]
    private static partial Regex SafeIdentifierRegex();
}
