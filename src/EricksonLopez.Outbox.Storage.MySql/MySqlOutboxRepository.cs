// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Extensions.Options;
using MySqlConnector;

namespace EricksonLopez.Outbox.Storage.MySql;

/// <summary>
/// Provides a MySQL implementation of <see cref="IOutboxRepository"/>.
/// </summary>
public sealed partial class MySqlOutboxRepository : IOutboxRepository
{
    private const int MaxBatchChunkSize = 400;

    private readonly Func<IDbConnection> _connectionFactory;
    private readonly OutboxRuntimeOptions _options;
    private readonly bool _allowAbstractDbTypes;

    private readonly string _insertSql;
    private readonly string _getMessageSql;
    private readonly string _markDispatchedSql;
    private readonly string _markFailedSql;
    private readonly string _renewLeaseSql;
    private readonly string _releaseInFlightSql;
    private readonly string _claimIdsSql;
    private readonly string _updateClaimedSql;
    private readonly string _hydrateSql;
    private readonly string _reclaimSql;
    private readonly string _countSql;
    private readonly string _purgeDispatchedSql;
    private readonly string _fullTableName;
    private readonly string _destinationTableName;
    private readonly string _instanceId;

    /// <summary>
    /// Initializes a new instance of the <see cref="MySqlOutboxRepository"/> class.
    /// </summary>
    /// <param name="connectionFactory">The factory that creates MySQL connections.</param>
    /// <param name="options">The runtime options containing thresholds and configurations.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connectionFactory"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The configured schema or table name contains invalid characters.</exception>
    public MySqlOutboxRepository(Func<IDbConnection> connectionFactory, IOptions<OutboxRuntimeOptions>? options = null)
        : this(connectionFactory, options, allowAbstractDbTypes: false)
    {
    }

    internal static MySqlOutboxRepository CreateForTesting(Func<IDbConnection> connectionFactory, IOptions<OutboxRuntimeOptions>? options = null) =>
        new(connectionFactory, options, allowAbstractDbTypes: true);

    private MySqlOutboxRepository(Func<IDbConnection> connectionFactory, IOptions<OutboxRuntimeOptions>? options, bool allowAbstractDbTypes)
    {
        _connectionFactory = connectionFactory ?? throw new ArgumentNullException(nameof(connectionFactory));
        _options = options?.Value ?? new OutboxRuntimeOptions();
        _allowAbstractDbTypes = allowAbstractDbTypes;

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

        _fullTableName = $"`{schema}`.`{table}`";
        _destinationTableName = _fullTableName;
        if (schema == "public" && table == "outbox_messages")
        {
            _fullTableName = $"`{table}`";
            _destinationTableName = _fullTableName;
        }

        _instanceId = _options.InstanceId ?? string.Empty;

        _insertSql = $@"
        INSERT IGNORE INTO {_fullTableName}
            (id, type, payload, correlation_id, causation_id, headers_json, state, created_at, updated_at, deliver_at, retry_count, fencing_token)
        VALUES
            (@Id, @MessageType, @Payload, @CorrelationId, @CausationId, @HeadersJson, 0, @CreatedAt, @CreatedAt, @DeliverAt, 0, 0);";

        _getMessageSql = $@"
        SELECT id, type, payload, correlation_id, causation_id, headers_json, created_at,
               processed_at, deliver_at, state, error, retry_count, fencing_token
        FROM {_fullTableName}
        WHERE id = @Id
        LIMIT 1;";

        _markDispatchedSql = _options.DeleteOnDispatch
            ? $@"
        DELETE FROM {_fullTableName}
        WHERE id IN @Ids
          AND state = 1
          AND (owner_id = @OwnerId OR owner_id IS NULL)
          AND @FencePredicate;"
            : $@"
        UPDATE {_fullTableName}
        SET state = 2,
            processed_at = UTC_TIMESTAMP(6),
            updated_at = UTC_TIMESTAMP(6),
            owner_id = NULL
        WHERE id IN @Ids
          AND state = 1
          AND (owner_id = @OwnerId OR owner_id IS NULL)
          AND @FencePredicate;";

        _markFailedSql = $@"
        UPDATE {_fullTableName}
        SET state = @State,
            error = @Error,
            updated_at = UTC_TIMESTAMP(6),
            owner_id = NULL,
            retry_count = retry_count + 1,
            deliver_at = CASE
                WHEN @State = 3 THEN DATE_ADD(UTC_TIMESTAMP(6), INTERVAL LEAST(CAST(POWER(2, LEAST(retry_count, 11)) * 10 AS SIGNED), @MaxBackoffSeconds) SECOND)
                ELSE deliver_at
            END
        WHERE id IN @Ids
          AND state = 1
          AND (owner_id = @OwnerId OR owner_id IS NULL)
          AND @FencePredicate;";

        _renewLeaseSql = $@"
        UPDATE {_fullTableName}
        SET updated_at = UTC_TIMESTAMP(6)
        WHERE id IN @Ids
          AND state = 1
          AND (owner_id = @OwnerId OR owner_id IS NULL)
          AND @FencePredicate;";

        _releaseInFlightSql = $@"
        UPDATE {_fullTableName}
        SET state = 0,
            updated_at = UTC_TIMESTAMP(6),
            owner_id = NULL,
            deliver_at = COALESCE(@DeliverAt, deliver_at)
        WHERE id IN @Ids
          AND state = 1
          AND (owner_id = @OwnerId OR owner_id IS NULL)
          AND @FencePredicate;";

        _claimIdsSql = $@"
            SELECT id
            FROM {_fullTableName}
            WHERE state IN (0, 3)
              AND (deliver_at IS NULL OR deliver_at <= UTC_TIMESTAMP(6))
              AND created_at >= DATE_SUB(UTC_TIMESTAMP(6), INTERVAL @MaxAgeSeconds SECOND)
            ORDER BY created_at ASC, id ASC
            LIMIT @BatchSize
            FOR UPDATE SKIP LOCKED;";

        _updateClaimedSql = $@"
            UPDATE {_fullTableName}
            SET state = 1, updated_at = UTC_TIMESTAMP(6), owner_id = @OwnerId, fencing_token = fencing_token + 1
            WHERE id IN ({{0}});";

        _hydrateSql = $@"
            SELECT id, type, payload, correlation_id, causation_id, headers_json, created_at,
                   processed_at, deliver_at, state, error, retry_count, fencing_token
            FROM {_fullTableName}
            WHERE id IN ({{0}})
            ORDER BY created_at ASC, id ASC;";

        _reclaimSql = $@"
            UPDATE {_fullTableName}
            SET state = CASE WHEN retry_count + 1 >= @MaxRetryCount THEN 4 ELSE 0 END,
                updated_at = UTC_TIMESTAMP(6),
                owner_id = NULL,
                retry_count = retry_count + 1,
                error = CASE WHEN retry_count + 1 >= @MaxRetryCount THEN 'Dead-lettered: Maximum retry limit exceeded during lease reclamation (poison message).' ELSE error END
            WHERE state = 1
              AND updated_at < DATE_SUB(UTC_TIMESTAMP(6), INTERVAL @StaleSeconds SECOND)
            ORDER BY updated_at ASC
            LIMIT @ReclaimLimit;";

        _countSql = $"SELECT COUNT(*) FROM {_fullTableName} WHERE state IN (0, 3);";

        _purgeDispatchedSql = $@"
            DELETE FROM {_fullTableName}
            WHERE state = 2
              AND (processed_at < @Cutoff OR (processed_at IS NULL AND updated_at < @Cutoff))
            ORDER BY created_at ASC
            LIMIT @BatchSize;";
    }

    /// <inheritdoc/>
    public async ValueTask InsertAsync(OutboxMessage record, IOutboxTransactionContext transaction, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(record);
        if (transaction is null)
        {
            throw new InvalidOperationException("Active database transaction is required.");
        }

        var conn = transaction.Connection as DbConnection
            ?? throw new InvalidOperationException("Transaction connection is null.");
        var dbTx = transaction.Transaction as DbTransaction
            ?? throw new InvalidOperationException("Active database transaction is required.");
        if (dbTx.Connection is not null && !ReferenceEquals(dbTx.Connection, conn))
        {
            throw new InvalidOperationException("Transaction does not belong to the provided connection.");
        }

        await using var cmd = conn.CreateCommand();
        cmd.Transaction = dbTx;
        cmd.CommandText = _insertSql;

        cmd.Parameters.Add(new MySqlParameter("@Id", record.Id));
        cmd.Parameters.Add(new MySqlParameter("@MessageType", record.MessageType));
        cmd.Parameters.Add(new MySqlParameter("@Payload", record.Payload.ToArray()));
        cmd.Parameters.Add(new MySqlParameter("@CorrelationId", record.CorrelationId ?? (object)DBNull.Value));
        cmd.Parameters.Add(new MySqlParameter("@CausationId", record.CausationId ?? (object)DBNull.Value));
        cmd.Parameters.Add(new MySqlParameter("@HeadersJson", record.Headers.ToArray()));
        cmd.Parameters.Add(new MySqlParameter("@CreatedAt", record.CreatedAt.UtcDateTime));
        cmd.Parameters.Add(new MySqlParameter("@DeliverAt", record.DeliverAt.HasValue ? record.DeliverAt.Value.UtcDateTime : (object)DBNull.Value));

        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask InsertBatchAsync(ReadOnlyMemory<OutboxMessage> records, IOutboxTransactionContext transaction, CancellationToken cancellationToken = default)
    {
        if (records.IsEmpty)
        {
            return;
        }

        cancellationToken.ThrowIfCancellationRequested();

        if (transaction is null)
        {
            throw new InvalidOperationException("Active database transaction is required.");
        }

        var conn = transaction.Connection as DbConnection;
        if (conn is null || (!_allowAbstractDbTypes && conn is not MySqlConnection))
        {
            throw new InvalidOperationException("Transaction connection is not a MySqlConnection.");
        }

        var mySqlTx = transaction.Transaction as DbTransaction;
        if (mySqlTx is null || (!_allowAbstractDbTypes && mySqlTx is not MySqlTransaction))
        {
            throw new InvalidOperationException("Active MySqlTransaction is required.");
        }

        if (mySqlTx.Connection is not null && !ReferenceEquals(mySqlTx.Connection, conn))
        {
            throw new InvalidOperationException("Transaction does not belong to the provided MySqlConnection.");
        }

        await InsertBatchMultiRowAsync(conn, mySqlTx, records, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<OutboxMessage>> FetchPendingAsync(int batchSize, CancellationToken cancellationToken = default)
    {
        await using var dbConn = (DbConnection)_connectionFactory();
        await dbConn.OpenAsync(cancellationToken).ConfigureAwait(false);

        await using var tx = await dbConn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
        long maxAgeSeconds = Math.Clamp((long)_options.MaxMessageAge.TotalSeconds, 1L, 1_000_000_000L);

        var claimedIds = new List<string>();
        await using (var cmd = dbConn.CreateCommand())
        {
            cmd.Transaction = tx;
            cmd.CommandText = _claimIdsSql;
            cmd.Parameters.Add(new MySqlParameter("@BatchSize", batchSize));
            cmd.Parameters.Add(new MySqlParameter("@MaxAgeSeconds", maxAgeSeconds));

            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                claimedIds.Add(reader.GetGuid(0).ToString());
            }
        }

        if (claimedIds.Count == 0)
        {
            await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
            return Array.Empty<OutboxMessage>();
        }

        await using (var updateCmd = dbConn.CreateCommand())
        {
            updateCmd.Transaction = tx;
            var paramNames = new string[claimedIds.Count];
            for (int i = 0; i < claimedIds.Count; i++)
            {
                var pName = $"@p{i}";
                paramNames[i] = pName;
                var p = updateCmd.CreateParameter();
                p.ParameterName = pName;
                p.Value = claimedIds[i];
                updateCmd.Parameters.Add(p);
            }

            var paramInClause = string.Join(",", paramNames);
            updateCmd.CommandText = _updateClaimedSql.Replace("{0}", paramInClause, StringComparison.Ordinal);
            var ownerParam = updateCmd.CreateParameter();
            ownerParam.ParameterName = "@OwnerId";
            ownerParam.Value = _instanceId;
            updateCmd.Parameters.Add(ownerParam);
            await updateCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        List<OutboxMessage> result;
        await using (var hydrateCmd = dbConn.CreateCommand())
        {
            hydrateCmd.Transaction = tx;
            var paramNames = new string[claimedIds.Count];
            for (int i = 0; i < claimedIds.Count; i++)
            {
                var pName = $"@p{i}";
                paramNames[i] = pName;
                var p = hydrateCmd.CreateParameter();
                p.ParameterName = pName;
                p.Value = claimedIds[i];
                hydrateCmd.Parameters.Add(p);
            }

            var paramInClause = string.Join(",", paramNames);
            hydrateCmd.CommandText = _hydrateSql.Replace("{0}", paramInClause, StringComparison.Ordinal);

            await using var reader = await hydrateCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            result = await ReadMessagesAsync(reader, claimedIds.Count, cancellationToken).ConfigureAwait(false);
        }

        await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
        return result;
    }

    /// <inheritdoc/>
    public async ValueTask<OutboxMessage?> GetMessageAsync(Guid id, CancellationToken cancellationToken = default)
    {
        await using var conn = (DbConnection)_connectionFactory();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _getMessageSql;
        cmd.Parameters.Add(new MySqlParameter("@Id", id.ToString()));

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        var list = await ReadMessagesAsync(reader, 1, cancellationToken).ConfigureAwait(false);
        return list.Count > 0 ? list[0] : null;
    }

    /// <inheritdoc/>
    public ValueTask<OutboxMessage?> GetMessageAsync(Guid id, DateTimeOffset? createdAtHint, CancellationToken cancellationToken = default) =>
        GetMessageAsync(id, cancellationToken);

    /// <inheritdoc/>
    public async ValueTask MarkAsDispatchedAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        await using var conn = (DbConnection)_connectionFactory();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);

        for (int offset = 0; offset < messages.Count; offset += MaxBatchChunkSize)
        {
            cancellationToken.ThrowIfCancellationRequested();
            int chunkLength = Math.Min(MaxBatchChunkSize, messages.Count - offset);

            await using var cmd = conn.CreateCommand();
            var (inClause, fencePredicate) = BindFencedIdParameters(cmd, messages, offset, chunkLength);
            cmd.Parameters.Add(new MySqlParameter("@OwnerId", _instanceId));
            cmd.CommandText = _markDispatchedSql
                .Replace("@Ids", inClause, StringComparison.Ordinal)
                .Replace("@FencePredicate", fencePredicate, StringComparison.Ordinal);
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

        await using var conn = (DbConnection)_connectionFactory();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);

        for (int offset = 0; offset < messages.Count; offset += MaxBatchChunkSize)
        {
            cancellationToken.ThrowIfCancellationRequested();
            int chunkLength = Math.Min(MaxBatchChunkSize, messages.Count - offset);

            await using var cmd = conn.CreateCommand();
            var (inClause, fencePredicate) = BindFencedIdParameters(cmd, messages, offset, chunkLength);
            cmd.CommandText = _markFailedSql
                .Replace("@Ids", inClause, StringComparison.Ordinal)
                .Replace("@FencePredicate", fencePredicate, StringComparison.Ordinal);
            cmd.Parameters.Add(new MySqlParameter("@State", isDeadLetter ? 4 : 3));
            cmd.Parameters.Add(new MySqlParameter("@Error", error ?? (object)DBNull.Value));
            cmd.Parameters.Add(new MySqlParameter("@OwnerId", _instanceId));
            cmd.Parameters.Add(new MySqlParameter("@MaxBackoffSeconds", Math.Max(1, _options.MaxBackoffSeconds)));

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

        await using var conn = (DbConnection)_connectionFactory();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);

        int renewed = 0;
        for (int offset = 0; offset < messages.Count; offset += MaxBatchChunkSize)
        {
            cancellationToken.ThrowIfCancellationRequested();
            int chunkLength = Math.Min(MaxBatchChunkSize, messages.Count - offset);

            await using var cmd = conn.CreateCommand();
            var (inClause, fencePredicate) = BindFencedIdParameters(cmd, messages, offset, chunkLength);
            cmd.Parameters.Add(new MySqlParameter("@OwnerId", _instanceId));
            cmd.CommandText = _renewLeaseSql
                .Replace("@Ids", inClause, StringComparison.Ordinal)
                .Replace("@FencePredicate", fencePredicate, StringComparison.Ordinal);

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

        await using var conn = (DbConnection)_connectionFactory();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);

        for (int offset = 0; offset < messages.Count; offset += MaxBatchChunkSize)
        {
            cancellationToken.ThrowIfCancellationRequested();
            int chunkLength = Math.Min(MaxBatchChunkSize, messages.Count - offset);

            await using var cmd = conn.CreateCommand();
            var (inClause, fencePredicate) = BindFencedIdParameters(cmd, messages, offset, chunkLength);
            cmd.Parameters.Add(new MySqlParameter("@OwnerId", _instanceId));
            cmd.Parameters.Add(new MySqlParameter("@DeliverAt", deliverAt.HasValue ? deliverAt.Value.UtcDateTime : (object)DBNull.Value));
            cmd.CommandText = _releaseInFlightSql
                .Replace("@Ids", inClause, StringComparison.Ordinal)
                .Replace("@FencePredicate", fencePredicate, StringComparison.Ordinal);

            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<int> ReclaimStaleMessagesAsync(TimeSpan staleTimeout, CancellationToken cancellationToken = default)
    {
        await using var conn = (DbConnection)_connectionFactory();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _reclaimSql;
        cmd.Parameters.Add(new MySqlParameter("@StaleSeconds", Math.Max(0, (int)staleTimeout.TotalSeconds)));
        cmd.Parameters.Add(new MySqlParameter("@MaxRetryCount", _options.MaxRetryCount));
        cmd.Parameters.Add(new MySqlParameter("@ReclaimLimit", Math.Max(1, _options.ReclaimBatchLimit)));

        return await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<long> GetPendingCountAsync(CancellationToken cancellationToken = default)
    {
        await using var conn = (DbConnection)_connectionFactory();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _countSql;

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

        await using var conn = (DbConnection)_connectionFactory();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _purgeDispatchedSql;

        var pCutoff = cmd.CreateParameter();
        pCutoff.ParameterName = "@Cutoff";
        pCutoff.Value = cutoff.UtcDateTime;
        cmd.Parameters.Add(pCutoff);

        var pBatchSize = cmd.CreateParameter();
        pBatchSize.ParameterName = "@BatchSize";
        pBatchSize.Value = batchSize;
        cmd.Parameters.Add(pBatchSize);

        return await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask InsertBatchMultiRowAsync(
        DbConnection conn,
        DbTransaction tx,
        ReadOnlyMemory<OutboxMessage> records,
        CancellationToken cancellationToken)
    {
        for (int offset = 0; offset < records.Length; offset += MaxBatchChunkSize)
        {
            cancellationToken.ThrowIfCancellationRequested();
            int chunkLength = Math.Min(MaxBatchChunkSize, records.Length - offset);
            var chunk = records.Slice(offset, chunkLength);

            var sb = new StringBuilder();
            sb.Append("INSERT IGNORE INTO ")
              .Append(_destinationTableName)
              .Append(" (id, type, payload, correlation_id, causation_id, headers_json, state, created_at, updated_at, deliver_at, retry_count, fencing_token) VALUES ");

            await using var cmd = conn.CreateCommand();
            cmd.Transaction = tx;

            var span = chunk.Span;
            for (int i = 0; i < span.Length; i++)
            {
                if (i > 0)
                {
                    sb.Append(',');
                }

                sb.Append(CultureInfo.InvariantCulture, $"(@Id{i},@Type{i},@Payload{i},@CorrId{i},@CausId{i},@Headers{i},0,@CreatedAt{i},@CreatedAt{i},@DeliverAt{i},0,0)");

                var r = span[i];
                cmd.Parameters.Add(new MySqlParameter($"@Id{i}", r.Id));
                cmd.Parameters.Add(new MySqlParameter($"@Type{i}", r.MessageType));
                cmd.Parameters.Add(new MySqlParameter($"@Payload{i}", r.Payload.ToArray()));
                cmd.Parameters.Add(new MySqlParameter($"@CorrId{i}", r.CorrelationId ?? (object)DBNull.Value));
                cmd.Parameters.Add(new MySqlParameter($"@CausId{i}", r.CausationId ?? (object)DBNull.Value));
                cmd.Parameters.Add(new MySqlParameter($"@Headers{i}", r.Headers.ToArray()));
                cmd.Parameters.Add(new MySqlParameter($"@CreatedAt{i}", r.CreatedAt.UtcDateTime));
                cmd.Parameters.Add(new MySqlParameter($"@DeliverAt{i}", r.DeliverAt.HasValue ? r.DeliverAt.Value.UtcDateTime : (object)DBNull.Value));
            }

            sb.Append(';');
            cmd.CommandText = sb.ToString();
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    private static async Task<List<OutboxMessage>> ReadMessagesAsync(
        DbDataReader reader,
        int capacity,
        CancellationToken cancellationToken)
    {
        var result = new List<OutboxMessage>(capacity);
        if (!reader.HasRows)
        {
            return result;
        }

        var idOrd = reader.GetOrdinal("id");
        var messageTypeOrd = reader.GetOrdinal("type");
        var payloadOrd = reader.GetOrdinal("payload");
        var correlationIdOrd = reader.GetOrdinal("correlation_id");
        var causationIdOrd = reader.GetOrdinal("causation_id");
        var headersOrd = reader.GetOrdinal("headers_json");
        var createdAtOrd = reader.GetOrdinal("created_at");
        var processedAtOrd = reader.GetOrdinal("processed_at");
        var deliverAtOrd = reader.GetOrdinal("deliver_at");
        var stateOrd = reader.GetOrdinal("state");
        var errorOrd = reader.GetOrdinal("error");
        var retryCountOrd = reader.GetOrdinal("retry_count");
        var fencingTokenOrd = TryGetOrdinal(reader, "fencing_token");

        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            var state = (OutboxMessageStatus)reader.GetInt32(stateOrd);
            var processedAt = reader.IsDBNull(processedAtOrd) ? (DateTime?)null : reader.GetDateTime(processedAtOrd);
            var deliverAt = reader.IsDBNull(deliverAtOrd) ? (DateTime?)null : reader.GetDateTime(deliverAtOrd);
            var fencingToken = fencingTokenOrd >= 0 && !reader.IsDBNull(fencingTokenOrd)
                ? Convert.ToInt64(reader.GetValue(fencingTokenOrd), CultureInfo.InvariantCulture)
                : 0L;

            result.Add(new OutboxMessage(
                Id: reader.GetGuid(idOrd),
                MessageType: reader.GetString(messageTypeOrd),
                Payload: reader.IsDBNull(payloadOrd) ? "{}"u8.ToArray() : reader.GetFieldValue<byte[]>(payloadOrd),
                CorrelationId: reader.IsDBNull(correlationIdOrd) ? null : reader.GetString(correlationIdOrd),
                CausationId: reader.IsDBNull(causationIdOrd) ? null : reader.GetString(causationIdOrd),
                Headers: reader.IsDBNull(headersOrd) ? "{}"u8.ToArray() : reader.GetFieldValue<byte[]>(headersOrd),
                CreatedAt: new DateTimeOffset(reader.GetDateTime(createdAtOrd), TimeSpan.Zero),
                ProcessedAt: processedAt.HasValue ? new DateTimeOffset(processedAt.Value, TimeSpan.Zero) : null,
                DeliverAt: deliverAt.HasValue ? new DateTimeOffset(deliverAt.Value, TimeSpan.Zero) : null,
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

    private static (string InClause, string FencePredicate) BindFencedIdParameters(
        DbCommand cmd,
        IReadOnlyList<OutboxMessage> messages,
        int offset,
        int chunkLength)
    {
        var inSb = new StringBuilder(chunkLength * 6 + 2);
        var fenceSb = new StringBuilder(chunkLength * 56 + 2);
        inSb.Append('(');
        fenceSb.Append('(');

        for (int i = 0; i < chunkLength; i++)
        {
            if (i > 0)
            {
                inSb.Append(',');
                fenceSb.Append(" OR ");
            }

            var idParamName = $"@p{i}";
            var fenceParamName = $"@f{i}";
            inSb.Append(idParamName);
            fenceSb.Append(CultureInfo.InvariantCulture, $"(id = {idParamName} AND ({fenceParamName} = 0 OR fencing_token = {fenceParamName}))");

            var msg = messages[offset + i];
            cmd.Parameters.Add(new MySqlParameter(idParamName, msg.Id.ToString()));
            cmd.Parameters.Add(new MySqlParameter(fenceParamName, msg.FencingToken));
        }

        inSb.Append(')');
        fenceSb.Append(')');
        return (inSb.ToString(), fenceSb.ToString());
    }

    [GeneratedRegex("^[a-zA-Z0-9_]+$", RegexOptions.None, 1000)]
    private static partial Regex SafeIdentifierRegex();
}
