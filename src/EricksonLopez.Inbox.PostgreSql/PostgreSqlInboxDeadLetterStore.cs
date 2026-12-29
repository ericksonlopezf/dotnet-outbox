// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Options;
using Npgsql;
using NpgsqlTypes;

namespace EricksonLopez.Inbox.PostgreSql;

/// <summary>
/// Provides a PostgreSQL Row-Level Security (RLS)-compatible implementation of <see cref="IInboxDeadLetterStore"/>
/// supporting atomic CTE replay from <c>inbox_dlq</c> back into <c>inbox_messages</c>, parameterized purge,
/// and live queue observability metrics over either <see cref="NpgsqlDataSource"/> or an active <see cref="DbConnection"/> / <see cref="DbTransaction"/>.
/// </summary>
public sealed partial class PostgreSqlInboxDeadLetterStore : IInboxDeadLetterStore
{
    [GeneratedRegex("^[a-zA-Z0-9_]+$", RegexOptions.None, 1000)]
    private static partial Regex SafeIdentifierRegex();

    private readonly Func<CancellationToken, ValueTask<DbConnection>>? _connectionFactory;
    private readonly bool _allowAbstractDbTypes;
    private readonly PostgreSqlInboxOptions _options;
    private readonly string _inboxTable;
    private readonly string _dlqTable;

    /// <summary>
    /// Initializes a new instance of the <see cref="PostgreSqlInboxDeadLetterStore"/> class backed by an <see cref="NpgsqlDataSource"/>.
    /// </summary>
    /// <param name="dataSource">The PostgreSQL data source used to open connections.</param>
    /// <param name="options">Optional inbox configuration options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="dataSource"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">Any configured schema, table, or column identifier in <paramref name="options"/> is invalid.</exception>
    [CLSCompliant(false)]
    public PostgreSqlInboxDeadLetterStore(NpgsqlDataSource dataSource, IOptions<PostgreSqlInboxOptions>? options = null)
        : this(options?.Value ?? new PostgreSqlInboxOptions(), dataSource ?? throw new ArgumentNullException(nameof(dataSource)))
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="PostgreSqlInboxDeadLetterStore"/> class for explicit transactional <see cref="DbConnection"/> execution.
    /// </summary>
    /// <param name="options">The inbox configuration options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="options"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">Any configured schema, table, or column identifier in <paramref name="options"/> is invalid.</exception>
    public PostgreSqlInboxDeadLetterStore(PostgreSqlInboxOptions options)
        : this(options ?? throw new ArgumentNullException(nameof(options)), dataSource: null)
    {
    }

    private PostgreSqlInboxDeadLetterStore(PostgreSqlInboxOptions options, NpgsqlDataSource? dataSource)
        : this(
            options,
            dataSource is null ? null : (ct => OpenDataSourceConnectionAsync(dataSource, ct)),
            allowAbstractDbTypes: false)
    {
    }

    private PostgreSqlInboxDeadLetterStore(
        PostgreSqlInboxOptions options,
        Func<CancellationToken, ValueTask<DbConnection>>? connectionFactory,
        bool allowAbstractDbTypes)
    {
        var effectiveQueueTable = string.IsNullOrWhiteSpace(options.QueueTableName) ? options.TableName : options.QueueTableName;
        ValidateIdentifier(options.SchemaName, nameof(options));
        ValidateIdentifier(effectiveQueueTable, nameof(options));
        ValidateIdentifier(options.DeadLetterTableName, nameof(options));
        ValidateIdentifier(options.CompanyColumnName, nameof(options));
        ValidateIdentifier(options.TenantColumnName, nameof(options));

        _options = options;
        _connectionFactory = connectionFactory;
        _allowAbstractDbTypes = allowAbstractDbTypes;
        _inboxTable = $"\"{options.SchemaName}\".\"{effectiveQueueTable}\"";
        _dlqTable = $"\"{options.SchemaName}\".\"{options.DeadLetterTableName}\"";
    }

    internal static PostgreSqlInboxDeadLetterStore CreateForTesting(
        Func<DbConnection> connectionFactory,
        PostgreSqlInboxOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(connectionFactory);
        return new PostgreSqlInboxDeadLetterStore(
            options ?? new PostgreSqlInboxOptions(),
            ct => OpenFactoryConnectionAsync(connectionFactory, ct),
            allowAbstractDbTypes: true);
    }

    /// <summary>
    /// Builds the compiled SQL statement used to atomically replay a DLQ entry back into the active inbox.
    /// </summary>
    /// <returns>The parameterized PostgreSQL CTE statement.</returns>
    public string BuildReplaySingleSql()
    {
        string companyCol = $"\"{_options.CompanyColumnName}\"";
        return $"""
            WITH moved AS (
                DELETE FROM {_dlqTable}
                WHERE id = @Id
                RETURNING id, {companyCol}, message_type, payload, received_at
            )
            INSERT INTO {_inboxTable} (id, {companyCol}, message_type, payload, received_at, processed_at, retry_count, error, idempotency_key)
            SELECT id, {companyCol}, message_type, payload, received_at, NULL, 0, NULL, message_type || ':' || id::text
            FROM moved
            ON CONFLICT (id) DO UPDATE
            SET processed_at = NULL,
                retry_count = 0,
                error = NULL;
            """;
    }

    /// <summary>
    /// Generates idempotent PostgreSQL DDL for the consumer Dead-Letter Queue table with <c>FORCE ROW LEVEL SECURITY</c>.
    /// </summary>
    /// <param name="schema">The PostgreSQL schema name. The default is <c>core</c>.</param>
    /// <param name="table">The Dead-Letter Queue table name. The default is <c>inbox_dlq</c>.</param>
    /// <returns>The PostgreSQL DDL script.</returns>
    /// <exception cref="ArgumentException"><paramref name="schema"/> or <paramref name="table"/> is not a valid SQL identifier.</exception>
    public static string BuildRlsDeadLetterTableDdl(string schema = "core", string table = "inbox_dlq")
    {
        ValidateIdentifier(schema, nameof(schema));
        ValidateIdentifier(table, nameof(table));

        return $$"""
            CREATE TABLE IF NOT EXISTS "{{schema}}"."{{table}}" (
                id UUID PRIMARY KEY,
                company_id UUID NOT NULL,
                message_type TEXT NOT NULL,
                payload JSONB NOT NULL,
                received_at TIMESTAMPTZ NOT NULL,
                retry_count INT NOT NULL,
                failed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                error TEXT NULL
            );
            CREATE INDEX IF NOT EXISTS "ix_{{table}}_failed_at" ON "{{schema}}"."{{table}}" (failed_at DESC);
            ALTER TABLE "{{schema}}"."{{table}}" ENABLE ROW LEVEL SECURITY;
            ALTER TABLE "{{schema}}"."{{table}}" FORCE ROW LEVEL SECURITY;
            DO $$
            BEGIN
                IF NOT EXISTS (
                    SELECT 1 FROM pg_policies
                    WHERE schemaname = '{{schema}}'
                      AND tablename = '{{table}}'
                      AND policyname = 'p_{{table}}_company_isolation'
                ) THEN
                    CREATE POLICY "p_{{table}}_company_isolation"
                        ON "{{schema}}"."{{table}}"
                        AS PERMISSIVE
                        FOR ALL
                        USING (
                            current_setting('app.current_plane', true) = 'CONTROL'
                            OR company_id = NULLIF(current_setting('app.current_company_id', true), '')::uuid
                        )
                        WITH CHECK (
                            current_setting('app.current_plane', true) = 'CONTROL'
                            OR company_id = NULLIF(current_setting('app.current_company_id', true), '')::uuid
                        );
                END IF;
            END
            $$;
            """;
    }

    /// <inheritdoc />
    public async ValueTask RecordDeadLetterAsync(
        InboxDeadLetterEntry entry,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(entry);
        var conn = await OpenRequiredConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using (conn.ConfigureAwait(false))
        {
            await RecordDeadLetterAsync(entry, conn, transaction: null, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Quarantines a failed message in the Dead-Letter Queue using the caller's active <see cref="DbConnection"/> and optional <see cref="DbTransaction"/>.
    /// </summary>
    /// <param name="entry">The dead-letter entry describing the failed message and failure diagnostics.</param>
    /// <param name="connection">The caller's active PostgreSQL database connection.</param>
    /// <param name="transaction">An optional database transaction to enlist the insert/upsert in.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous quarantine operation.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="entry"/> or <paramref name="connection"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="connection"/> or <paramref name="transaction"/> is not a compatible PostgreSQL connection or transaction.</exception>
    public async ValueTask RecordDeadLetterAsync(
        InboxDeadLetterEntry entry,
        DbConnection connection,
        DbTransaction? transaction = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(entry);
        var (npgsqlConn, npgsqlTx) = EnsureNpgsql(connection, transaction);
        string companyCol = $"\"{_options.CompanyColumnName}\"";
        var companyId = entry.CompanyId ?? _options.AmbientCompanyIdResolver?.Invoke();

        string sql = $"""
            INSERT INTO {_dlqTable} (id, {companyCol}, message_type, payload, received_at, retry_count, failed_at, error)
            VALUES (
                @Id,
                COALESCE(@CompanyId, NULLIF(current_setting('app.current_company_id', true), '')::uuid),
                @MessageType,
                @Payload::jsonb,
                @ReceivedAt,
                @RetryCount,
                @FailedAt,
                @Error
            )
            ON CONFLICT (id) DO UPDATE
            SET retry_count = EXCLUDED.retry_count,
                failed_at = EXCLUDED.failed_at,
                error = EXCLUDED.error;
            """;

        await using var cmd = CreateCommand(sql, npgsqlConn, npgsqlTx);
        cmd.Parameters.Add(new NpgsqlParameter("Id", NpgsqlDbType.Uuid) { Value = entry.Id });
        cmd.Parameters.Add(new NpgsqlParameter("CompanyId", NpgsqlDbType.Uuid)
        {
            Value = companyId.HasValue && companyId.Value != Guid.Empty ? companyId.Value : DBNull.Value
        });
        cmd.Parameters.Add(new NpgsqlParameter("MessageType", NpgsqlDbType.Text) { Value = entry.MessageType });
        cmd.Parameters.Add(new NpgsqlParameter("Payload", NpgsqlDbType.Jsonb) { Value = string.IsNullOrWhiteSpace(entry.Payload) ? "{}" : entry.Payload });
        cmd.Parameters.Add(new NpgsqlParameter("ReceivedAt", NpgsqlDbType.TimestampTz) { Value = entry.ReceivedAt });
        cmd.Parameters.Add(new NpgsqlParameter("RetryCount", NpgsqlDbType.Integer) { Value = entry.RetryCount });
        cmd.Parameters.Add(new NpgsqlParameter("FailedAt", NpgsqlDbType.TimestampTz) { Value = entry.FailedAt });
        cmd.Parameters.Add(new NpgsqlParameter("Error", NpgsqlDbType.Text) { Value = (object?)entry.Error ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<InboxDeadLetterEntry>> GetDeadLettersAsync(
        int limit = 100,
        int offset = 0,
        string? messageType = null,
        CancellationToken cancellationToken = default)
    {
        var conn = await OpenRequiredConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using (conn.ConfigureAwait(false))
        {
            return await GetDeadLettersAsync(conn, transaction: null, limit, offset, messageType, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Retrieves quarantined DLQ messages using the caller's active <see cref="DbConnection"/> and optional <see cref="DbTransaction"/>.
    /// </summary>
    /// <param name="connection">The caller's active PostgreSQL database connection.</param>
    /// <param name="transaction">An optional database transaction.</param>
    /// <param name="limit">The maximum number of entries to return, clamped between <c>1</c> and <c>1000</c>. The default is <c>100</c>.</param>
    /// <param name="offset">The zero-based number of entries to skip (clamped to a minimum of <c>0</c>). The default is <c>0</c>.</param>
    /// <param name="messageType">An optional message type filter, or <see langword="null"/> to include all types.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous operation.
    /// The result contains a read-only list of matching <see cref="InboxDeadLetterEntry"/> records; never <see langword="null"/>.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="connection"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="connection"/> or <paramref name="transaction"/> is not a compatible PostgreSQL connection or transaction.</exception>
    public async ValueTask<IReadOnlyList<InboxDeadLetterEntry>> GetDeadLettersAsync(
        DbConnection connection,
        DbTransaction? transaction = null,
        int limit = 100,
        int offset = 0,
        string? messageType = null,
        CancellationToken cancellationToken = default)
    {
        var (npgsqlConn, npgsqlTx) = EnsureNpgsql(connection, transaction);
        int safeLimit = Math.Clamp(limit, 1, 1000);
        int safeOffset = Math.Max(0, offset);
        string companyCol = $"\"{_options.CompanyColumnName}\"";

        string sql = $"""
            SELECT id, {companyCol}, message_type, payload::text, received_at, retry_count, failed_at, error
            FROM {_dlqTable}
            WHERE (@MessageType IS NULL OR message_type = @MessageType)
            ORDER BY failed_at DESC, id ASC
            LIMIT @Limit OFFSET @Offset;
            """;

        await using var cmd = CreateCommand(sql, npgsqlConn, npgsqlTx);
        cmd.Parameters.Add(new NpgsqlParameter("MessageType", NpgsqlDbType.Text)
        {
            Value = string.IsNullOrWhiteSpace(messageType) ? DBNull.Value : messageType.Trim()
        });
        cmd.Parameters.Add(new NpgsqlParameter("Limit", NpgsqlDbType.Integer) { Value = safeLimit });
        cmd.Parameters.Add(new NpgsqlParameter("Offset", NpgsqlDbType.Integer) { Value = safeOffset });

        var list = new List<InboxDeadLetterEntry>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            list.Add(ReadEntry(reader));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<InboxDeadLetterEntry?> GetByIdAsync(Guid id, CancellationToken cancellationToken = default)
    {
        var conn = await OpenRequiredConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using (conn.ConfigureAwait(false))
        {
            return await GetByIdAsync(id, conn, transaction: null, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Retrieves a single quarantined DLQ message using the caller's active <see cref="DbConnection"/> and optional <see cref="DbTransaction"/>.
    /// </summary>
    /// <param name="id">The unique identifier of the dead-letter entry.</param>
    /// <param name="connection">The caller's active PostgreSQL database connection.</param>
    /// <param name="transaction">An optional database transaction.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous operation.
    /// The result contains the matching <see cref="InboxDeadLetterEntry"/>, or <see langword="null"/> if not found.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="connection"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="connection"/> or <paramref name="transaction"/> is not a compatible PostgreSQL connection or transaction.</exception>
    public async ValueTask<InboxDeadLetterEntry?> GetByIdAsync(
        Guid id,
        DbConnection connection,
        DbTransaction? transaction = null,
        CancellationToken cancellationToken = default)
    {
        var (npgsqlConn, npgsqlTx) = EnsureNpgsql(connection, transaction);
        string companyCol = $"\"{_options.CompanyColumnName}\"";
        string sql = $"""
            SELECT id, {companyCol}, message_type, payload::text, received_at, retry_count, failed_at, error
            FROM {_dlqTable}
            WHERE id = @Id;
            """;

        await using var cmd = CreateCommand(sql, npgsqlConn, npgsqlTx);
        cmd.Parameters.Add(new NpgsqlParameter("Id", NpgsqlDbType.Uuid) { Value = id });
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        return await reader.ReadAsync(cancellationToken).ConfigureAwait(false) ? ReadEntry(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask<bool> ReplayAsync(Guid id, CancellationToken cancellationToken = default)
    {
        var conn = await OpenRequiredConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using (conn.ConfigureAwait(false))
        {
            return await ReplayAsync(id, conn, transaction: null, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Atomically moves a quarantined DLQ message back into the active inbox within the caller's <see cref="DbConnection"/> and optional <see cref="DbTransaction"/>.
    /// </summary>
    /// <param name="id">The unique identifier of the dead-letter entry to replay.</param>
    /// <param name="connection">The caller's active PostgreSQL database connection.</param>
    /// <param name="transaction">An optional database transaction.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains <see langword="true"/> if <paramref name="id"/> was non-empty and replayed; otherwise, <see langword="false"/>.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="connection"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="connection"/> or <paramref name="transaction"/> is not a compatible PostgreSQL connection or transaction.</exception>
    public async ValueTask<bool> ReplayAsync(
        Guid id,
        DbConnection connection,
        DbTransaction? transaction = null,
        CancellationToken cancellationToken = default)
    {
        if (id == Guid.Empty)
        {
            return false;
        }

        var (npgsqlConn, npgsqlTx) = EnsureNpgsql(connection, transaction);
        await using var cmd = CreateCommand(BuildReplaySingleSql(), npgsqlConn, npgsqlTx);
        cmd.Parameters.Add(new NpgsqlParameter("Id", NpgsqlDbType.Uuid) { Value = id });
        int affected = await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        return affected > 0;
    }

    /// <inheritdoc />
    public async ValueTask<int> ReplayBatchAsync(IReadOnlyCollection<Guid> ids, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(ids);
        if (ids.Count == 0)
        {
            return 0;
        }

        var conn = await OpenRequiredConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using (conn.ConfigureAwait(false))
        {
            return await ReplayBatchAsync(ids, conn, transaction: null, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Atomically replays a batch of quarantined DLQ messages back into the active inbox within the caller's <see cref="DbConnection"/> and optional <see cref="DbTransaction"/>.
    /// </summary>
    /// <param name="ids">The collection of dead-letter entry identifiers to replay.</param>
    /// <param name="connection">The caller's active PostgreSQL database connection.</param>
    /// <param name="transaction">An optional database transaction.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains the number of entries replayed.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="ids"/> or <paramref name="connection"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="connection"/> or <paramref name="transaction"/> is not a compatible PostgreSQL connection or transaction.</exception>
    public async ValueTask<int> ReplayBatchAsync(
        IReadOnlyCollection<Guid> ids,
        DbConnection connection,
        DbTransaction? transaction = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(ids);
        if (ids.Count == 0)
        {
            return 0;
        }

        var (npgsqlConn, npgsqlTx) = EnsureNpgsql(connection, transaction);
        string companyCol = $"\"{_options.CompanyColumnName}\"";
        string sql = $"""
            WITH moved AS (
                DELETE FROM {_dlqTable}
                WHERE id = ANY(@Ids)
                RETURNING id, {companyCol}, message_type, payload, received_at
            )
            INSERT INTO {_inboxTable} (id, {companyCol}, message_type, payload, received_at, processed_at, retry_count, error, idempotency_key)
            SELECT id, {companyCol}, message_type, payload, received_at, NULL, 0, NULL, message_type || ':' || id::text
            FROM moved
            ON CONFLICT (id) DO UPDATE
            SET processed_at = NULL,
                retry_count = 0,
                error = NULL;
            """;

        await using var cmd = CreateCommand(sql, npgsqlConn, npgsqlTx);
        cmd.Parameters.Add(new NpgsqlParameter("Ids", NpgsqlDbType.Array | NpgsqlDbType.Uuid) { Value = ids.ToArray() });
        return await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<int> PurgeAsync(
        DateTimeOffset? failedBefore = null,
        string? messageType = null,
        CancellationToken cancellationToken = default)
    {
        var conn = await OpenRequiredConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using (conn.ConfigureAwait(false))
        {
            return await PurgeAsync(conn, transaction: null, failedBefore, messageType, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Permanently deletes quarantined DLQ messages using the caller's active <see cref="DbConnection"/> and optional <see cref="DbTransaction"/>.
    /// </summary>
    /// <param name="connection">The caller's active PostgreSQL database connection.</param>
    /// <param name="transaction">An optional database transaction.</param>
    /// <param name="failedBefore">An optional exclusive UTC cutoff; entries that failed strictly before this timestamp are deleted.</param>
    /// <param name="messageType">An optional message type filter, or <see langword="null"/> to purge across all message types.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous operation.
    /// The result contains the number of purged entries.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="connection"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="connection"/> or <paramref name="transaction"/> is not a compatible PostgreSQL connection or transaction.</exception>
    public async ValueTask<int> PurgeAsync(
        DbConnection connection,
        DbTransaction? transaction = null,
        DateTimeOffset? failedBefore = null,
        string? messageType = null,
        CancellationToken cancellationToken = default)
    {
        var (npgsqlConn, npgsqlTx) = EnsureNpgsql(connection, transaction);
        string sql = $"""
            DELETE FROM {_dlqTable}
            WHERE (@FailedBefore IS NULL OR failed_at < @FailedBefore)
              AND (@MessageType IS NULL OR message_type = @MessageType);
            """;

        await using var cmd = CreateCommand(sql, npgsqlConn, npgsqlTx);
        cmd.Parameters.Add(new NpgsqlParameter("FailedBefore", NpgsqlDbType.TimestampTz)
        {
            Value = failedBefore.HasValue ? failedBefore.Value : DBNull.Value
        });
        cmd.Parameters.Add(new NpgsqlParameter("MessageType", NpgsqlDbType.Text)
        {
            Value = string.IsNullOrWhiteSpace(messageType) ? DBNull.Value : messageType.Trim()
        });

        return await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<InboxDeadLetterMetrics> GetMetricsAsync(CancellationToken cancellationToken = default)
    {
        var conn = await OpenRequiredConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using (conn.ConfigureAwait(false))
        {
            return await GetMetricsAsync(conn, transaction: null, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Computes live operational health metrics across the consumer Inbox and Dead-Letter Queue using the caller's <see cref="DbConnection"/> and optional <see cref="DbTransaction"/>.
    /// </summary>
    /// <param name="connection">The caller's active PostgreSQL database connection.</param>
    /// <param name="transaction">An optional database transaction.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous operation.
    /// The result contains the aggregated <see cref="InboxDeadLetterMetrics"/> snapshot.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="connection"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="connection"/> or <paramref name="transaction"/> is not a compatible PostgreSQL connection or transaction.</exception>
    public async ValueTask<InboxDeadLetterMetrics> GetMetricsAsync(
        DbConnection connection,
        DbTransaction? transaction = null,
        CancellationToken cancellationToken = default)
    {
        var (npgsqlConn, npgsqlTx) = EnsureNpgsql(connection, transaction);
        string summarySql = $"""
            SELECT
                (SELECT COUNT(*)::bigint FROM {_dlqTable}) AS dlq_count,
                (SELECT MIN(failed_at) FROM {_dlqTable}) AS oldest_dlq_at,
                (SELECT COUNT(*)::bigint FROM {_inboxTable} WHERE processed_at IS NULL) AS pending_count,
                (SELECT COUNT(*)::bigint FROM {_inboxTable} WHERE processed_at IS NULL AND (retry_count > 0 OR error IS NOT NULL)) AS failed_count;
            """;

        long dlqCount = 0;
        DateTimeOffset? oldest = null;
        long pendingCount = 0;
        long failedCount = 0;

        await using (var summaryCmd = CreateCommand(summarySql, npgsqlConn, npgsqlTx))
        await using (var reader = await summaryCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                dlqCount = reader.GetInt64(0);
                oldest = reader.IsDBNull(1) ? null : reader.GetFieldValue<DateTimeOffset>(1);
                pendingCount = reader.GetInt64(2);
                failedCount = reader.GetInt64(3);
            }
        }

        var byType = new Dictionary<string, long>(StringComparer.Ordinal);
        string breakdownSql = $"""
            SELECT message_type, COUNT(*)::bigint
            FROM {_dlqTable}
            GROUP BY message_type
            ORDER BY COUNT(*) DESC, message_type ASC;
            """;

        await using (var breakdownCmd = CreateCommand(breakdownSql, npgsqlConn, npgsqlTx))
        await using (var reader = await breakdownCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                byType[reader.GetString(0)] = reader.GetInt64(1);
            }
        }

        return new InboxDeadLetterMetrics(dlqCount, pendingCount, failedCount, oldest, byType);
    }

    private static InboxDeadLetterEntry ReadEntry(DbDataReader reader) =>
        new(
            Id: reader.GetGuid(0),
            MessageType: reader.GetString(2),
            Payload: reader.GetString(3),
            ReceivedAt: reader.GetFieldValue<DateTimeOffset>(4),
            RetryCount: reader.GetInt32(5),
            FailedAt: reader.GetFieldValue<DateTimeOffset>(6),
            Error: reader.IsDBNull(7) ? null : reader.GetString(7),
            CompanyId: reader.IsDBNull(1) ? null : reader.GetGuid(1));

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
        var conn = factory() ?? throw new InvalidOperationException("The configured connection factory returned null.");
        if (conn.State != ConnectionState.Open)
        {
            await conn.OpenAsync(ct).ConfigureAwait(false);
        }

        return conn;
    }

    private async ValueTask<DbConnection> OpenRequiredConnectionAsync(CancellationToken ct)
    {
        if (_connectionFactory is null)
        {
            throw new InvalidOperationException("NpgsqlDataSource was not configured; use the transactional DbConnection overload.");
        }

        return await _connectionFactory(ct).ConfigureAwait(false);
    }

    private (DbConnection Connection, DbTransaction? Transaction) EnsureNpgsql(
        DbConnection connection,
        DbTransaction? transaction)
    {
        ArgumentNullException.ThrowIfNull(connection);
        if (!_allowAbstractDbTypes && connection is not NpgsqlConnection)
        {
            throw new InvalidOperationException("PostgreSqlInboxDeadLetterStore requires an NpgsqlConnection.");
        }

        if (!_allowAbstractDbTypes && transaction is not null && transaction is not NpgsqlTransaction)
        {
            throw new InvalidOperationException("PostgreSqlInboxDeadLetterStore requires an NpgsqlTransaction.");
        }

        return (connection, transaction);
    }

    private static void ValidateIdentifier(string identifier, string paramName)
    {
        if (string.IsNullOrWhiteSpace(identifier) || !SafeIdentifierRegex().IsMatch(identifier))
        {
            throw new ArgumentException($"Invalid SQL identifier '{identifier}'.", paramName);
        }
    }
}
