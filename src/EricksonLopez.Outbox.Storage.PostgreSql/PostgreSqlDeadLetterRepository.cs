// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Extensions.Options;
using Npgsql;

namespace EricksonLopez.Outbox.Storage.PostgreSql;

/// <summary>
/// Provides a PostgreSQL implementation of <see cref="IDeadLetterRepository"/>.
/// </summary>
public sealed class PostgreSqlDeadLetterRepository : IPostgreSqlDeadLetterRepository
{
    private readonly Func<CancellationToken, ValueTask<DbConnection>> _openConnectionAsync;
    private readonly bool _allowAbstractDbTypes;
    private readonly PostgreSqlStorageOptions _storageOptions;

    private readonly string _insertSql;
    private readonly string _getSql;
    private readonly string _deleteSql;
    private readonly string _purgeSql;
    private readonly string _moveSql;

    /// <inheritdoc/>
    public bool IsFirstPartyImplementation => true;

    /// <summary>
    /// Initializes a new instance of the <see cref="PostgreSqlDeadLetterRepository"/> class.
    /// </summary>
    /// <param name="dataSource">The PostgreSQL data source.</param>
    /// <param name="options">The outbox runtime options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="dataSource"/> or <paramref name="options"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The configured schema or table name in <paramref name="options"/> contains invalid characters.</exception>
    [CLSCompliant(false)]
    public PostgreSqlDeadLetterRepository(
        NpgsqlDataSource dataSource,
        IOptionsMonitor<OutboxRuntimeOptions> options)
        : this(dataSource, options, null)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="PostgreSqlDeadLetterRepository"/> class with storage options.
    /// </summary>
    /// <param name="dataSource">The PostgreSQL data source.</param>
    /// <param name="options">The outbox runtime options.</param>
    /// <param name="storageOptions">The PostgreSQL storage options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="dataSource"/> or <paramref name="options"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The configured schema or table name in <paramref name="options"/> contains invalid characters.</exception>
    [CLSCompliant(false)]
    public PostgreSqlDeadLetterRepository(
        NpgsqlDataSource dataSource,
        IOptionsMonitor<OutboxRuntimeOptions> options,
        IOptions<PostgreSqlStorageOptions>? storageOptions)
        : this(
            dataSource is null ? throw new ArgumentNullException(nameof(dataSource)) : (ct => OpenDataSourceConnectionAsync(dataSource, ct)),
            options,
            storageOptions,
            allowAbstractDbTypes: false)
    {
    }

    internal static PostgreSqlDeadLetterRepository CreateForTesting(
        Func<DbConnection> connectionFactory,
        IOptionsMonitor<OutboxRuntimeOptions> options,
        IOptions<PostgreSqlStorageOptions>? storageOptions = null)
    {
        ArgumentNullException.ThrowIfNull(connectionFactory);
        return new PostgreSqlDeadLetterRepository(
            ct => OpenFactoryConnectionAsync(connectionFactory, ct),
            options,
            storageOptions,
            allowAbstractDbTypes: true);
    }

    private PostgreSqlDeadLetterRepository(
        Func<CancellationToken, ValueTask<DbConnection>> openConnectionAsync,
        IOptionsMonitor<OutboxRuntimeOptions> options,
        IOptions<PostgreSqlStorageOptions>? storageOptions,
        bool allowAbstractDbTypes)
    {
        _openConnectionAsync = openConnectionAsync;
        ArgumentNullException.ThrowIfNull(options);
        _storageOptions = storageOptions?.Value ?? new PostgreSqlStorageOptions();
        _allowAbstractDbTypes = allowAbstractDbTypes;

        var rawSchema = options.CurrentValue.SchemaName;
        var rawTable = options.CurrentValue.TableName;

        if (!string.IsNullOrWhiteSpace(rawSchema) && !System.Text.RegularExpressions.Regex.IsMatch(rawSchema, "^[a-zA-Z0-9_]+$", System.Text.RegularExpressions.RegexOptions.None, TimeSpan.FromSeconds(1)))
            throw new ArgumentException("Schema name contains invalid characters.", nameof(options));
        if (string.IsNullOrEmpty(rawTable) || !System.Text.RegularExpressions.Regex.IsMatch(rawTable, "^[a-zA-Z0-9_]+$", System.Text.RegularExpressions.RegexOptions.None, TimeSpan.FromSeconds(1)))
            throw new ArgumentException("Table name contains invalid characters.", nameof(options));

        var schema = string.IsNullOrWhiteSpace(rawSchema) ? "public" : rawSchema;
        var table = rawTable + "_dead_letters";
        var fullTableName = $"\"{schema}\".\"{table}\"";
        var messagesTableName = $"\"{schema}\".\"{rawTable}\"";

        _insertSql = $@"
            INSERT INTO {fullTableName} (id, original_message_id, type, payload, correlation_id, causation_id, headers_json, created_at, dead_lettered_at, retry_count, error_reason, last_error)
            VALUES (@Id, @OriginalMessageId, @Type, @Payload, @CorrelationId, @CausationId, @HeadersJson, @CreatedAt, @DeadLetteredAt, @RetryCount, @ErrorReason, @LastError)
            ON CONFLICT DO NOTHING;";

        _getSql = $@"
            SELECT id, original_message_id, type, payload, correlation_id, causation_id, headers_json, created_at, dead_lettered_at, retry_count, error_reason, last_error
            FROM {fullTableName}
            WHERE (@After IS NULL OR dead_lettered_at > @After)
            ORDER BY dead_lettered_at ASC
            LIMIT @Limit;";

        _deleteSql = $"DELETE FROM {fullTableName} WHERE id = @Id;";
        _purgeSql = $"DELETE FROM {fullTableName} WHERE dead_lettered_at < @OlderThan;";

        _moveSql = $@"
            WITH moved AS (
                DELETE FROM {messagesTableName}
                WHERE id = @Id
                RETURNING id, type, payload, correlation_id, causation_id, headers_json, created_at, retry_count
            )
            INSERT INTO {fullTableName}
                (id, original_message_id, type, payload, correlation_id, causation_id, headers_json, created_at, dead_lettered_at, retry_count, error_reason, last_error)
            SELECT
                gen_random_uuid(), id, type, payload, correlation_id, causation_id, COALESCE(headers_json, '{{}}'::jsonb), created_at, NOW(), @RetryCount, @ErrorReason, @LastError
            FROM moved
            RETURNING original_message_id;";
    }

    /// <inheritdoc/>
    public async ValueTask InsertAsync(
        DeadLetterMessage message,
        IOutboxTransactionContext? transaction = default,
        CancellationToken cancellationToken = default)
    {
        DbConnection? conn = null;
        bool closeConn = false;

        if (transaction != null)
        {
            conn = transaction.Connection as DbConnection;
            if (conn is null || (!_allowAbstractDbTypes && conn is not NpgsqlConnection))
            {
                throw new InvalidOperationException("Transaction must be associated with an NpgsqlConnection.");
            }
        }
        else
        {
            conn = await _openConnectionAsync(cancellationToken).ConfigureAwait(false);
            closeConn = true;
        }

        try
        {
            await using var cmd = CreateCommand(_insertSql, conn, transaction?.Transaction as DbTransaction);

            var payloadArray = message.Payload.ToByteArray();
            var payloadDbType = _storageOptions.UseBinaryPayload
                ? NpgsqlTypes.NpgsqlDbType.Bytea
                : NpgsqlTypes.NpgsqlDbType.Jsonb;

            cmd.Parameters.Add(new NpgsqlParameter("Id", NpgsqlTypes.NpgsqlDbType.Uuid) { Value = message.Id });
            cmd.Parameters.Add(new NpgsqlParameter("OriginalMessageId", NpgsqlTypes.NpgsqlDbType.Uuid) { Value = message.OriginalMessageId });
            cmd.Parameters.Add(new NpgsqlParameter("Type", NpgsqlTypes.NpgsqlDbType.Varchar) { Value = message.MessageType });
            cmd.Parameters.Add(new NpgsqlParameter("Payload", payloadDbType) { Value = payloadArray });
            cmd.Parameters.Add(new NpgsqlParameter("CorrelationId", NpgsqlTypes.NpgsqlDbType.Varchar) { Value = (object?)message.CorrelationId ?? DBNull.Value });
            cmd.Parameters.Add(new NpgsqlParameter("CausationId", NpgsqlTypes.NpgsqlDbType.Varchar) { Value = (object?)message.CausationId ?? DBNull.Value });

            var headersArray = message.Headers.IsEmpty ? "{}"u8.ToArray() : message.Headers.ToByteArray();
            cmd.Parameters.Add(new NpgsqlParameter("HeadersJson", NpgsqlTypes.NpgsqlDbType.Jsonb) { Value = headersArray });

            cmd.Parameters.Add(new NpgsqlParameter("CreatedAt", NpgsqlTypes.NpgsqlDbType.TimestampTz) { Value = message.CreatedAt });
            cmd.Parameters.Add(new NpgsqlParameter("DeadLetteredAt", NpgsqlTypes.NpgsqlDbType.TimestampTz) { Value = message.DeadLetteredAt });
            cmd.Parameters.Add(new NpgsqlParameter("RetryCount", NpgsqlTypes.NpgsqlDbType.Integer) { Value = message.RetryCount });
            cmd.Parameters.Add(new NpgsqlParameter("ErrorReason", NpgsqlTypes.NpgsqlDbType.Text) { Value = message.Reason ?? "Unknown" });
            cmd.Parameters.Add(new NpgsqlParameter("LastError", NpgsqlTypes.NpgsqlDbType.Text) { Value = (object?)message.LastError ?? DBNull.Value });

            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            if (closeConn && conn != null)
            {
                await conn.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<DeadLetterMessage>> GetAsync(
        int limit = 100,
        DateTimeOffset? after = null,
        CancellationToken cancellationToken = default)
    {
        await using var conn = await _openConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var cmd = CreateCommand(_getSql, conn, tx: null);
        cmd.Parameters.Add(new NpgsqlParameter("After", NpgsqlTypes.NpgsqlDbType.TimestampTz) { Value = (object?)after ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("Limit", NpgsqlTypes.NpgsqlDbType.Integer) { Value = limit });

        var results = new List<DeadLetterMessage>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            var id = reader.GetGuid(0);
            var originalMessageId = reader.GetGuid(1);
            var type = reader.GetString(2);
            // Read JSONB columns directly as byte[] — avoids the UTF-8→UTF-16→UTF-8 round-trip
            // that would occur if using reader.GetString() + Encoding.UTF8.GetBytes().
            var payloadBytes = reader.IsDBNull(3) ? "{}".Select(c => (byte)c).ToArray() : reader.GetFieldValue<byte[]>(3);
            var correlationId = reader.IsDBNull(4) ? null : reader.GetString(4);
            var causationId = reader.IsDBNull(5) ? null : reader.GetString(5);
            var headersBytes = reader.IsDBNull(6) ? "{}".Select(c => (byte)c).ToArray() : reader.GetFieldValue<byte[]>(6);
            var createdAt = reader.GetFieldValue<DateTimeOffset>(7);
            var deadLetteredAt = reader.GetFieldValue<DateTimeOffset>(8);
            var retryCount = reader.GetInt32(9);
            var errorReason = reader.GetString(10);
            var lastError = reader.IsDBNull(11) ? null : reader.GetString(11);

            results.Add(new DeadLetterMessage(
                id,
                originalMessageId,
                type,
                payloadBytes,
                correlationId,
                causationId,
                headersBytes,
                createdAt,
                deadLetteredAt,
                retryCount,
                errorReason,
                lastError
            ));
        }
        return results;
    }

    /// <inheritdoc/>
    public async ValueTask DeleteAsync(Guid id, CancellationToken cancellationToken = default)
    {
        await using var conn = await _openConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var cmd = CreateCommand(_deleteSql, conn, tx: null);
        cmd.Parameters.Add(new NpgsqlParameter("Id", NpgsqlTypes.NpgsqlDbType.Uuid) { Value = id });
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask PurgeAsync(DateTimeOffset olderThan, CancellationToken cancellationToken = default)
    {
        await using var conn = await _openConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var cmd = CreateCommand(_purgeSql, conn, tx: null);
        cmd.Parameters.Add(new NpgsqlParameter("OlderThan", NpgsqlTypes.NpgsqlDbType.TimestampTz) { Value = olderThan });
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<bool> MoveToDeadLetterAsync(
        Guid messageId,
        string reason,
        string? lastError,
        int retryCount,
        IOutboxTransactionContext? transaction = default,
        CancellationToken cancellationToken = default)
    {
        DbConnection? conn = null;
        bool closeConn = false;

        if (transaction != null)
        {
            conn = transaction.Connection as DbConnection;
            if (conn is null || (!_allowAbstractDbTypes && conn is not NpgsqlConnection))
            {
                throw new InvalidOperationException("Transaction must be associated with an NpgsqlConnection.");
            }
        }
        else
        {
            conn = await _openConnectionAsync(cancellationToken).ConfigureAwait(false);
            closeConn = true;
        }

        try
        {
            await using var cmd = CreateCommand(_moveSql, conn, transaction?.Transaction as DbTransaction);
            cmd.Parameters.Add(new NpgsqlParameter("Id", NpgsqlTypes.NpgsqlDbType.Uuid) { Value = messageId });
            cmd.Parameters.Add(new NpgsqlParameter("ErrorReason", NpgsqlTypes.NpgsqlDbType.Text) { Value = reason ?? "Maximum retries exceeded" });
            cmd.Parameters.Add(new NpgsqlParameter("LastError", NpgsqlTypes.NpgsqlDbType.Text) { Value = (object?)lastError ?? DBNull.Value });
            cmd.Parameters.Add(new NpgsqlParameter("RetryCount", NpgsqlTypes.NpgsqlDbType.Integer) { Value = retryCount });

            var result = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            return result != null && result != DBNull.Value;
        }
        finally
        {
            if (closeConn && conn != null)
            {
                await conn.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    /// <inheritdoc/>
    public async ValueTask<bool> HandleFailedDeliveryAsync(
        Guid messageId,
        int currentRetryCount,
        string reason,
        string? lastError,
        IOutboxTransactionContext? transaction = default,
        CancellationToken cancellationToken = default)
    {
        int nextRetry = currentRetryCount + 1;
        if (nextRetry >= _storageOptions.MaxDeliveryRetries)
        {
            return await MoveToDeadLetterAsync(messageId, reason, lastError, nextRetry, transaction, cancellationToken).ConfigureAwait(false);
        }

        return false;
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

    private static async ValueTask<DbConnection> OpenDataSourceConnectionAsync(NpgsqlDataSource dataSource, CancellationToken ct) =>
        await dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);

    private static async ValueTask<DbConnection> OpenFactoryConnectionAsync(Func<DbConnection> factory, CancellationToken ct)
    {
        var conn = factory() ?? throw new InvalidOperationException("The configured PostgreSQL connection factory returned null.");
        if (conn.State != ConnectionState.Open)
        {
            await conn.OpenAsync(ct).ConfigureAwait(false);
        }

        return conn;
    }
}








