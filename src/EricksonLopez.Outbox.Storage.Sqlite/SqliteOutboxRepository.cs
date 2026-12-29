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
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Outbox.Storage.Sqlite;

/// <summary>
/// Provides an SQLite-specific implementation of <see cref="IOutboxRepository"/>.
/// </summary>
public sealed partial class SqliteOutboxRepository : IOutboxRepository
{
    private const int MaxBatchChunkSize = 400;

    private readonly Func<IDbConnection> _connectionFactory;
    private readonly OutboxRuntimeOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly string _ownerId;

    private readonly string _insertSql;
    private readonly string _fetchPendingSql;
    private readonly string _getMessageSql;
    private readonly string _markDispatchedSql;
    private readonly string _markFailedSql;
    private readonly string _renewLeaseSql;
    private readonly string _releaseInFlightSql;
    private readonly string _reclaimSql;
    private readonly string _countSql;
    private readonly string _purgeDispatchedSql;
    private readonly string _fullTableName;

    /// <summary>
    /// Initializes a new instance of the <see cref="SqliteOutboxRepository"/> class.
    /// </summary>
    /// <param name="connectionFactory">The factory that creates SQLite connections.</param>
    /// <param name="options">The runtime options containing thresholds and configurations.</param>
    /// <param name="timeProvider">Optional time provider used for deterministic UTC timestamp generation.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connectionFactory"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The configured table name contains invalid characters.</exception>
    public SqliteOutboxRepository(
        Func<IDbConnection> connectionFactory,
        IOptions<OutboxRuntimeOptions>? options = null,
        TimeProvider? timeProvider = null)
    {
        _connectionFactory = connectionFactory ?? throw new ArgumentNullException(nameof(connectionFactory));
        _options = options?.Value ?? new OutboxRuntimeOptions();
        _timeProvider = timeProvider ?? TimeProvider.System;
        _ownerId = string.IsNullOrWhiteSpace(_options.InstanceId)
            ? Guid.NewGuid().ToString("D")
            : _options.InstanceId;

        var table = _options.TableName;

        if (string.IsNullOrEmpty(table) || !SafeIdentifierRegex().IsMatch(table))
        {
            throw new ArgumentException("Table name contains invalid characters.", nameof(options));
        }

        _fullTableName = table == "outbox_messages" ? "outbox_messages" : $"\"{table}\"";

        _insertSql = $@"
        INSERT INTO {_fullTableName}
            (id, type, payload, correlation_id, causation_id, headers_json, state, created_at, updated_at, deliver_at, retry_count, fencing_token)
        VALUES
            (@Id, @MessageType, @Payload, @CorrelationId, @CausationId, @HeadersJson, 0, @CreatedAt, @CreatedAt, @DeliverAt, 0, 0)
        ON CONFLICT (id) DO NOTHING;";

        _fetchPendingSql = $@"
        WITH batch AS (
            SELECT id
            FROM {_fullTableName}
            WHERE state IN (0, 3)
              AND (deliver_at IS NULL OR deliver_at <= @Now)
              AND created_at >= @MinCreatedAt
            ORDER BY created_at ASC, id ASC
            LIMIT @BatchSize
        )
        UPDATE {_fullTableName}
        SET state = 1, updated_at = @Now, owner_id = @OwnerId, fencing_token = fencing_token + 1
        WHERE id IN batch
        RETURNING id AS Id, type AS MessageType, payload AS Payload, correlation_id AS CorrelationId,
                  causation_id AS CausationId, headers_json AS HeadersJson, created_at AS CreatedAt,
                  processed_at AS ProcessedAt, deliver_at AS DeliverAt, state AS State, retry_count AS RetryCount, error AS Error, fencing_token AS FencingToken;";

        _getMessageSql = $@"
        SELECT id AS Id, type AS MessageType, payload AS Payload, correlation_id AS CorrelationId,
               causation_id AS CausationId, headers_json AS HeadersJson, created_at AS CreatedAt,
               processed_at AS ProcessedAt, deliver_at AS DeliverAt, state AS State, retry_count AS RetryCount, error AS Error, fencing_token AS FencingToken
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
            processed_at = @Now,
            updated_at = @Now,
            owner_id = NULL
        WHERE id IN @Ids
          AND state = 1
          AND (owner_id = @OwnerId OR owner_id IS NULL)
          AND @FencePredicate;";

        _markFailedSql = $@"
        UPDATE {_fullTableName}
        SET state = @State,
            error = @Error,
            updated_at = @UpdatedAt,
            owner_id = NULL,
            retry_count = retry_count + 1,
            deliver_at = CASE
                WHEN @State = 3 THEN CASE retry_count
                    WHEN 0 THEN @Deliver0
                    WHEN 1 THEN @Deliver1
                    WHEN 2 THEN @Deliver2
                    WHEN 3 THEN @Deliver3
                    WHEN 4 THEN @Deliver4
                    WHEN 5 THEN @Deliver5
                    WHEN 6 THEN @Deliver6
                    WHEN 7 THEN @Deliver7
                    WHEN 8 THEN @Deliver8
                    WHEN 9 THEN @Deliver9
                    WHEN 10 THEN @Deliver10
                    WHEN 11 THEN @Deliver11
                    ELSE @DeliverMax
                END
                ELSE deliver_at
            END
        WHERE id IN @Ids
          AND state = 1
          AND (owner_id = @OwnerId OR owner_id IS NULL)
          AND @FencePredicate;";

        _renewLeaseSql = $@"
        UPDATE {_fullTableName}
        SET updated_at = @Now
        WHERE id IN @Ids
          AND state = 1
          AND (owner_id = @OwnerId OR owner_id IS NULL)
          AND @FencePredicate;";

        _releaseInFlightSql = $@"
        UPDATE {_fullTableName}
        SET state = 0,
            updated_at = @Now,
            owner_id = NULL,
            deliver_at = COALESCE(@DeliverAt, deliver_at)
        WHERE id IN @Ids
          AND state = 1
          AND (owner_id = @OwnerId OR owner_id IS NULL)
          AND @FencePredicate;";

        _reclaimSql = $@"
            UPDATE {_fullTableName}
            SET state = CASE WHEN retry_count + 1 >= @MaxRetryCount THEN 4 ELSE 0 END,
                updated_at = @Now,
                owner_id = NULL,
                retry_count = retry_count + 1,
                error = CASE WHEN retry_count + 1 >= @MaxRetryCount THEN 'Dead-lettered: Maximum retry/reclaim limit exceeded during lease reclamation (poison message).' ELSE error END
            WHERE id IN (
                SELECT id
                FROM {_fullTableName}
                WHERE state = 1
                  AND updated_at <= @StaleTime
                ORDER BY updated_at ASC
                LIMIT @ReclaimLimit
            );";

        _countSql = $"SELECT COUNT(*) FROM {_fullTableName} WHERE state IN (0, 3);";

        _purgeDispatchedSql = $@"
            DELETE FROM {_fullTableName}
            WHERE id IN (
                SELECT id FROM {_fullTableName}
                WHERE state = 2
                  AND (processed_at < @Cutoff OR (processed_at IS NULL AND updated_at < @Cutoff))
                ORDER BY created_at ASC
                LIMIT @BatchSize
            );";
    }

    /// <inheritdoc/>
    public async ValueTask InsertAsync(OutboxMessage record, IOutboxTransactionContext transaction, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(record);
        var (conn, dbTx) = ValidateTransaction(transaction);

        await using var cmd = conn.CreateCommand();
        cmd.Transaction = dbTx;
        cmd.CommandText = _insertSql;
        cmd.Parameters.Add(new SqliteParameter("@Id", record.Id.ToString()));
        cmd.Parameters.Add(new SqliteParameter("@MessageType", record.MessageType));
        cmd.Parameters.Add(new SqliteParameter("@Payload", record.Payload.ToArray()));
        cmd.Parameters.Add(new SqliteParameter("@CorrelationId", record.CorrelationId ?? (object)DBNull.Value));
        cmd.Parameters.Add(new SqliteParameter("@CausationId", record.CausationId ?? (object)DBNull.Value));
        cmd.Parameters.Add(new SqliteParameter("@HeadersJson", record.Headers.ToArray()));
        cmd.Parameters.Add(new SqliteParameter("@CreatedAt", FormatUtcTimestamp(record.CreatedAt)));
        cmd.Parameters.Add(new SqliteParameter("@DeliverAt", record.DeliverAt.HasValue ? FormatUtcTimestamp(record.DeliverAt.Value) : (object)DBNull.Value));

        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask InsertBatchAsync(ReadOnlyMemory<OutboxMessage> records, IOutboxTransactionContext transaction, CancellationToken cancellationToken = default)
    {
        if (records.IsEmpty)
        {
            return;
        }

        var (conn, dbTx) = ValidateTransaction(transaction);

        for (int offset = 0; offset < records.Length; offset += MaxBatchChunkSize)
        {
            cancellationToken.ThrowIfCancellationRequested();
            int chunkLength = Math.Min(MaxBatchChunkSize, records.Length - offset);
            var chunk = records.Slice(offset, chunkLength);

            await using var cmd = conn.CreateCommand();
            cmd.Transaction = dbTx;

            var sb = new StringBuilder();
            sb.Append("INSERT INTO ")
              .Append(_fullTableName)
              .Append(" (id, type, payload, correlation_id, causation_id, headers_json, state, created_at, updated_at, deliver_at, retry_count, fencing_token) VALUES ");

            var span = chunk.Span;
            for (int i = 0; i < span.Length; i++)
            {
                var r = span[i];
                sb.AppendFormat(
                    CultureInfo.InvariantCulture,
                    "(@Id{0}, @Type{0}, @Payload{0}, @CorrelationId{0}, @CausationId{0}, @HeadersJson{0}, 0, @CreatedAt{0}, @CreatedAt{0}, @DeliverAt{0}, 0, 0)",
                    i);

                if (i < span.Length - 1)
                {
                    sb.Append(", ");
                }

                cmd.Parameters.Add(new SqliteParameter($"@Id{i}", r.Id.ToString()));
                cmd.Parameters.Add(new SqliteParameter($"@Type{i}", r.MessageType));
                cmd.Parameters.Add(new SqliteParameter($"@Payload{i}", r.Payload.ToArray()));
                cmd.Parameters.Add(new SqliteParameter($"@CorrelationId{i}", r.CorrelationId ?? (object)DBNull.Value));
                cmd.Parameters.Add(new SqliteParameter($"@CausationId{i}", r.CausationId ?? (object)DBNull.Value));
                cmd.Parameters.Add(new SqliteParameter($"@HeadersJson{i}", r.Headers.ToArray()));
                cmd.Parameters.Add(new SqliteParameter($"@CreatedAt{i}", FormatUtcTimestamp(r.CreatedAt)));
                cmd.Parameters.Add(new SqliteParameter($"@DeliverAt{i}", r.DeliverAt.HasValue ? FormatUtcTimestamp(r.DeliverAt.Value) : (object)DBNull.Value));
            }

            sb.Append(" ON CONFLICT (id) DO NOTHING;");
            cmd.CommandText = sb.ToString();

            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<OutboxMessage>> FetchPendingAsync(int batchSize, CancellationToken cancellationToken = default)
    {
        var now = _timeProvider.GetUtcNow();
        await using var conn = (DbConnection)_connectionFactory();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _fetchPendingSql;
        cmd.Parameters.Add(new SqliteParameter("@BatchSize", batchSize));
        cmd.Parameters.Add(new SqliteParameter("@Now", FormatUtcTimestamp(now)));
        cmd.Parameters.Add(new SqliteParameter("@MinCreatedAt", FormatUtcTimestamp(now.Subtract(_options.MaxMessageAge))));
        cmd.Parameters.Add(new SqliteParameter("@OwnerId", _ownerId));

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
    public async ValueTask<OutboxMessage?> GetMessageAsync(Guid id, CancellationToken cancellationToken = default)
    {
        await using var conn = (DbConnection)_connectionFactory();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _getMessageSql;
        cmd.Parameters.Add(new SqliteParameter("@Id", id.ToString()));

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        var result = await ReadMessagesAsync(reader, 1, cancellationToken).ConfigureAwait(false);
        return result.Count > 0 ? result[0] : null;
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

        var nowStr = FormatUtcTimestamp(_timeProvider.GetUtcNow());
        await using var conn = (DbConnection)_connectionFactory();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);

        for (int offset = 0; offset < messages.Count; offset += MaxBatchChunkSize)
        {
            cancellationToken.ThrowIfCancellationRequested();
            int chunkLength = Math.Min(MaxBatchChunkSize, messages.Count - offset);

            await using var cmd = conn.CreateCommand();
            var (inClause, fencePredicate) = BindFencedIdParameters(cmd, messages, offset, chunkLength);
            cmd.Parameters.Add(new SqliteParameter("@OwnerId", _ownerId));
            if (!_options.DeleteOnDispatch)
            {
                cmd.Parameters.Add(new SqliteParameter("@Now", nowStr));
            }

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

        var now = _timeProvider.GetUtcNow();
        var updatedAtStr = FormatUtcTimestamp(now);
        var maxBackoffSeconds = Math.Max(1L, _options.MaxBackoffSeconds);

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
            cmd.Parameters.Add(new SqliteParameter("@State", isDeadLetter ? 4 : 3));
            cmd.Parameters.Add(new SqliteParameter("@Error", error ?? (object)DBNull.Value));
            cmd.Parameters.Add(new SqliteParameter("@UpdatedAt", updatedAtStr));
            cmd.Parameters.Add(new SqliteParameter("@OwnerId", _ownerId));

            for (int retry = 0; retry <= 11; retry++)
            {
                long backoffSeconds = Math.Min((1L << retry) * 10L, maxBackoffSeconds);
                cmd.Parameters.Add(new SqliteParameter($"@Deliver{retry}", FormatUtcTimestamp(now.AddSeconds(backoffSeconds))));
            }

            long maxCappedSeconds = Math.Min((1L << 11) * 10L, maxBackoffSeconds);
            cmd.Parameters.Add(new SqliteParameter("@DeliverMax", FormatUtcTimestamp(now.AddSeconds(maxCappedSeconds))));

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

        var nowStr = FormatUtcTimestamp(_timeProvider.GetUtcNow());
        await using var conn = (DbConnection)_connectionFactory();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);

        int renewed = 0;
        for (int offset = 0; offset < messages.Count; offset += MaxBatchChunkSize)
        {
            cancellationToken.ThrowIfCancellationRequested();
            int chunkLength = Math.Min(MaxBatchChunkSize, messages.Count - offset);

            await using var cmd = conn.CreateCommand();
            var (inClause, fencePredicate) = BindFencedIdParameters(cmd, messages, offset, chunkLength);
            cmd.Parameters.Add(new SqliteParameter("@Now", nowStr));
            cmd.Parameters.Add(new SqliteParameter("@OwnerId", _ownerId));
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

        var nowStr = FormatUtcTimestamp(_timeProvider.GetUtcNow());
        object deliverAtParam = deliverAt.HasValue ? FormatUtcTimestamp(deliverAt.Value) : DBNull.Value;
        await using var conn = (DbConnection)_connectionFactory();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);

        for (int offset = 0; offset < messages.Count; offset += MaxBatchChunkSize)
        {
            cancellationToken.ThrowIfCancellationRequested();
            int chunkLength = Math.Min(MaxBatchChunkSize, messages.Count - offset);

            await using var cmd = conn.CreateCommand();
            var (inClause, fencePredicate) = BindFencedIdParameters(cmd, messages, offset, chunkLength);
            cmd.Parameters.Add(new SqliteParameter("@Now", nowStr));
            cmd.Parameters.Add(new SqliteParameter("@DeliverAt", deliverAtParam));
            cmd.Parameters.Add(new SqliteParameter("@OwnerId", _ownerId));
            cmd.CommandText = _releaseInFlightSql
                .Replace("@Ids", inClause, StringComparison.Ordinal)
                .Replace("@FencePredicate", fencePredicate, StringComparison.Ordinal);

            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<int> ReclaimStaleMessagesAsync(TimeSpan staleTimeout, CancellationToken cancellationToken = default)
    {
        var now = _timeProvider.GetUtcNow();
        await using var conn = (DbConnection)_connectionFactory();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _reclaimSql;
        cmd.Parameters.Add(new SqliteParameter("@Now", FormatUtcTimestamp(now)));
        cmd.Parameters.Add(new SqliteParameter("@StaleTime", FormatUtcTimestamp(now.Subtract(staleTimeout))));
        cmd.Parameters.Add(new SqliteParameter("@MaxRetryCount", _options.MaxRetryCount));
        cmd.Parameters.Add(new SqliteParameter("@ReclaimLimit", Math.Max(1, _options.ReclaimBatchLimit)));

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
        cmd.Parameters.Add(new SqliteParameter("@Cutoff", FormatUtcTimestamp(cutoff)));
        cmd.Parameters.Add(new SqliteParameter("@BatchSize", batchSize));

        return await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static (DbConnection Connection, DbTransaction Transaction) ValidateTransaction(IOutboxTransactionContext transaction)
    {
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

        return (conn, dbTx);
    }

    private static string FormatUtcTimestamp(DateTimeOffset value) =>
        value.UtcDateTime.ToString("O", CultureInfo.InvariantCulture);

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

        var idOrd = reader.GetOrdinal("Id");
        var messageTypeOrd = reader.GetOrdinal("MessageType");
        var payloadOrd = reader.GetOrdinal("Payload");
        var correlationIdOrd = reader.GetOrdinal("CorrelationId");
        var causationIdOrd = reader.GetOrdinal("CausationId");
        var headersOrd = reader.GetOrdinal("HeadersJson");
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
            var state = (OutboxMessageStatus)reader.GetInt64(stateOrd);
            var processedAtString = reader.IsDBNull(processedAtOrd) ? null : reader.GetString(processedAtOrd);
            var deliverAtString = reader.IsDBNull(deliverAtOrd) ? null : reader.GetString(deliverAtOrd);
            var fencingToken = fencingTokenOrd >= 0 && !reader.IsDBNull(fencingTokenOrd)
                ? Convert.ToInt64(reader.GetValue(fencingTokenOrd), CultureInfo.InvariantCulture)
                : 0L;

            result.Add(new OutboxMessage(
                Id: Guid.Parse(reader.GetString(idOrd)),
                MessageType: reader.GetString(messageTypeOrd),
                Payload: reader.IsDBNull(payloadOrd) ? "{}"u8.ToArray() : reader.GetFieldValue<byte[]>(payloadOrd),
                CorrelationId: reader.IsDBNull(correlationIdOrd) ? null : reader.GetString(correlationIdOrd),
                CausationId: reader.IsDBNull(causationIdOrd) ? null : reader.GetString(causationIdOrd),
                Headers: reader.IsDBNull(headersOrd) ? "{}"u8.ToArray() : reader.GetFieldValue<byte[]>(headersOrd),
                CreatedAt: DateTimeOffset.Parse(reader.GetString(createdAtOrd), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
                ProcessedAt: string.IsNullOrEmpty(processedAtString) ? null : DateTimeOffset.Parse(processedAtString, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
                DeliverAt: string.IsNullOrEmpty(deliverAtString) ? null : DateTimeOffset.Parse(deliverAtString, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
                Status: state,
                RetryCount: (int)reader.GetInt64(retryCountOrd),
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
            cmd.Parameters.Add(new SqliteParameter(idParamName, msg.Id.ToString()));
            cmd.Parameters.Add(new SqliteParameter(fenceParamName, msg.FencingToken));
        }

        inSb.Append(')');
        fenceSb.Append(')');
        return (inSb.ToString(), fenceSb.ToString());
    }

    [GeneratedRegex("^[a-zA-Z0-9_]+$", RegexOptions.None, 1000)]
    private static partial Regex SafeIdentifierRegex();
}
