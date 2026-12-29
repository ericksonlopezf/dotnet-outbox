// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Extensions.Options;
using Npgsql;
using NpgsqlTypes;

namespace EricksonLopez.Outbox.Storage.PostgreSql;

/// <summary>
/// Provides a PostgreSQL-specific implementation of <see cref="IOutboxRepository"/> supporting
/// <c>FOR UPDATE SKIP LOCKED</c>, configurable lease columns (<c>owner_id</c> / <c>locked_by</c> + <c>locked_until</c>),
/// <c>SECURITY DEFINER</c> multi-tenant Row-Level Security (RLS) worker functions, and transaction-scoped GUC callbacks.
/// </summary>
public sealed partial class PostgreSqlOutboxRepository : IOutboxRepository
{
    private readonly Func<CancellationToken, ValueTask<DbConnection>> _openConnectionAsync;
    private readonly bool _allowAbstractDbTypes;
    private readonly Func<DbConnection, IReadOnlyList<OutboxMessage>, string, CancellationToken, Task>? _binaryImportHandler;
    private readonly OutboxRuntimeOptions _options;
    private readonly PostgreSqlStorageOptions _postgreSqlOptions;

    private readonly string _insertSql;
    private readonly string _insertBatchSql;
    private readonly string _fetchPendingSql;
    private readonly string? _claimPendingFunctionSql;
    private readonly string _markDispatchedSql;
    private readonly string? _completeMessageFunctionQualified;
    private readonly string? _completeBatchFunctionSql;
    private readonly string _markFailedSql;
    private readonly string? _failMessageFunctionQualified;
    private readonly string? _failBatchFunctionSql;
    private readonly string _reclaimSql;
    private readonly string? _reclaimFunctionSql;
    private readonly string _renewLeaseSql;
    private readonly string _releaseInFlightSql;
    private readonly string _pendingCountSql;
    private readonly string? _pendingCountFunctionSql;
    private readonly string _insertBulkSql;
    private readonly string _purgeDispatchedSql;
    private readonly Guid _instanceId;
    private readonly string _ownerIdText;
    private readonly int _leaseSeconds;

    /// <summary>
    /// Initializes a new instance of the <see cref="PostgreSqlOutboxRepository"/> class.
    /// </summary>
    /// <param name="dataSource">The PostgreSQL data source used to open connections.</param>
    /// <param name="options">Optional outbox runtime configuration options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="dataSource"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The configured schema or table name in <paramref name="options"/> contains invalid characters.</exception>
    [CLSCompliant(false)]
    public PostgreSqlOutboxRepository(NpgsqlDataSource dataSource, IOptions<OutboxRuntimeOptions>? options = null)
        : this(dataSource, options, null)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="PostgreSqlOutboxRepository"/> class with storage options.
    /// </summary>
    /// <param name="dataSource">The PostgreSQL data source used to open connections.</param>
    /// <param name="options">Optional outbox runtime configuration options.</param>
    /// <param name="postgreSqlOptions">Optional PostgreSQL-specific storage and RLS configuration options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="dataSource"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">A configured schema, table, column, or stored function identifier contains invalid characters.</exception>
    [CLSCompliant(false)]
    public PostgreSqlOutboxRepository(
        NpgsqlDataSource dataSource,
        IOptions<OutboxRuntimeOptions>? options,
        IOptions<PostgreSqlStorageOptions>? postgreSqlOptions)
        : this(
            dataSource is null ? throw new ArgumentNullException(nameof(dataSource)) : (ct => OpenDataSourceConnectionAsync(dataSource, ct)),
            options,
            postgreSqlOptions,
            allowAbstractDbTypes: false,
            binaryImportHandler: null)
    {
    }

    internal static PostgreSqlOutboxRepository CreateForTesting(
        Func<DbConnection> connectionFactory,
        IOptions<OutboxRuntimeOptions>? options = null,
        IOptions<PostgreSqlStorageOptions>? postgreSqlOptions = null,
        Func<DbConnection, IReadOnlyList<OutboxMessage>, string, CancellationToken, Task>? binaryImportHandler = null)
    {
        ArgumentNullException.ThrowIfNull(connectionFactory);
        return new PostgreSqlOutboxRepository(
            ct => OpenFactoryConnectionAsync(connectionFactory, ct),
            options,
            postgreSqlOptions,
            allowAbstractDbTypes: true,
            binaryImportHandler: binaryImportHandler);
    }

    private PostgreSqlOutboxRepository(
        Func<CancellationToken, ValueTask<DbConnection>> openConnectionAsync,
        IOptions<OutboxRuntimeOptions>? options,
        IOptions<PostgreSqlStorageOptions>? postgreSqlOptions,
        bool allowAbstractDbTypes,
        Func<DbConnection, IReadOnlyList<OutboxMessage>, string, CancellationToken, Task>? binaryImportHandler)
    {
        _openConnectionAsync = openConnectionAsync;
        _allowAbstractDbTypes = allowAbstractDbTypes;
        _binaryImportHandler = binaryImportHandler;
        _options = options?.Value ?? new OutboxRuntimeOptions();
        _postgreSqlOptions = postgreSqlOptions?.Value ?? new PostgreSqlStorageOptions();

        var schema = _options.SchemaName;
        var table = _options.TableName;

        if (!SchemaNameRegex().IsMatch(schema))
            throw new ArgumentException("Schema name contains invalid characters.", nameof(options));
        if (!SchemaNameRegex().IsMatch(table))
            throw new ArgumentException("Table name contains invalid characters.", nameof(options));

        var tenantCol = _postgreSqlOptions.TenantColumnName;
        if (_postgreSqlOptions.EnableTenantColumn &&
            (string.IsNullOrWhiteSpace(tenantCol) || !SchemaNameRegex().IsMatch(tenantCol)))
        {
            throw new ArgumentException("Tenant column name contains invalid characters.", nameof(postgreSqlOptions));
        }

        var lockOwnerCol = _postgreSqlOptions.LockOwnerColumnName;
        if (string.IsNullOrWhiteSpace(lockOwnerCol) || !SchemaNameRegex().IsMatch(lockOwnerCol))
        {
            throw new ArgumentException("Lock owner column name contains invalid characters.", nameof(postgreSqlOptions));
        }

        var leaseExpCol = _postgreSqlOptions.LeaseExpirationColumnName;
        if (!string.IsNullOrWhiteSpace(leaseExpCol) && !SchemaNameRegex().IsMatch(leaseExpCol))
        {
            throw new ArgumentException("Lease expiration column name contains invalid characters.", nameof(postgreSqlOptions));
        }

        var fallbackTenantFn = _postgreSqlOptions.TenantInsertFallbackSqlFunction;
        if (!string.IsNullOrWhiteSpace(fallbackTenantFn) && !SafeZeroArgFunctionCallRegex().IsMatch(fallbackTenantFn))
        {
            throw new ArgumentException("Tenant insert fallback SQL function contains invalid characters.", nameof(postgreSqlOptions));
        }

        var fallbackCompanyFn = _postgreSqlOptions.CompanyInsertFallbackSqlFunction;
        if (!string.IsNullOrWhiteSpace(fallbackCompanyFn) && !SafeZeroArgFunctionCallRegex().IsMatch(fallbackCompanyFn))
        {
            throw new ArgumentException("Company insert fallback SQL function contains invalid characters.", nameof(postgreSqlOptions));
        }

        var fullTableName = $@"""{schema}"".""{table}""";
        _instanceId = Guid.TryParse(_options.InstanceId, out var parsedInstanceGuid) ? parsedInstanceGuid : Guid.CreateVersion7();
        _ownerIdText = string.IsNullOrWhiteSpace(_options.InstanceId) ? _instanceId.ToString("D") : _options.InstanceId;
        _leaseSeconds = Math.Max(1, (int)_postgreSqlOptions.LeaseDuration.TotalSeconds);

        var insertTenantColumn = _postgreSqlOptions.EnableTenantColumn ? $@", ""{tenantCol}""" : string.Empty;
        string insertTenantValue = string.Empty;
        string insertBatchTenantSelect = string.Empty;
        string insertBatchTenantUnnestArg = string.Empty;
        string insertBatchTenantUnnestAlias = string.Empty;

        if (_postgreSqlOptions.EnableTenantColumn)
        {
            insertBatchTenantUnnestAlias = ", tenant_id";
            if (_postgreSqlOptions.TenantColumnIsUuid && !string.IsNullOrWhiteSpace(fallbackTenantFn))
            {
                insertTenantValue = $", COALESCE(@TenantId, {fallbackTenantFn})";
                insertBatchTenantUnnestArg = ",\n                @TenantIds::uuid[]";
                insertBatchTenantSelect = $",\n                COALESCE(u.tenant_id, {fallbackTenantFn})";
            }
            else if (_postgreSqlOptions.TenantColumnIsUuid)
            {
                insertTenantValue = ", @TenantId";
                insertBatchTenantUnnestArg = ",\n                @TenantIds::uuid[]";
                insertBatchTenantSelect = ",\n                u.tenant_id";
            }
            else
            {
                insertTenantValue = ", @TenantId";
                insertBatchTenantUnnestArg = ",\n                @TenantIds::varchar[]";
                insertBatchTenantSelect = ",\n                u.tenant_id";
            }
        }

        _insertSql = $@"
            INSERT INTO {fullTableName}
                (id, type, payload, correlation_id, causation_id, headers_json, deliver_at, state, created_at, updated_at, retry_count{insertTenantColumn})
            VALUES
                (@Id, @MessageType, @Payload, @CorrelationId, @CausationId, @HeadersJson, @DeliverAt, 0, @CreatedAt, @CreatedAt, 0{insertTenantValue})
            ON CONFLICT DO NOTHING;";

        var payloadArrayCast = _postgreSqlOptions.UseBinaryPayload ? "@Payloads::bytea[]" : "@Payloads::jsonb[]";

        _insertBatchSql = $@"
            INSERT INTO {fullTableName}
                (id, type, payload, correlation_id, causation_id, headers_json, state, created_at, updated_at, deliver_at, retry_count{insertTenantColumn})
            SELECT
                u.id,
                u.type,
                u.payload,
                u.correlation_id,
                u.causation_id,
                u.headers_json,
                0,
                u.created_at,
                u.created_at,
                u.deliver_at,
                0{insertBatchTenantSelect}
            FROM unnest(
                @Ids::uuid[],
                @Types::varchar[],
                {payloadArrayCast},
                @CorrelationIds::varchar[],
                @CausationIds::varchar[],
                @Headers::jsonb[],
                @CreatedAts::timestamptz[],
                @DeliverAts::timestamptz[]{insertBatchTenantUnnestArg}
            ) AS u(id, type, payload, correlation_id, causation_id, headers_json, created_at, deliver_at{insertBatchTenantUnnestAlias})
            ON CONFLICT DO NOTHING;";

        var returningTenantColumn = _postgreSqlOptions.EnableTenantColumn ? $@", m.""{tenantCol}""" : string.Empty;
        var lockClause = _postgreSqlOptions.UseSkipLocked ? "FOR UPDATE SKIP LOCKED" : "FOR UPDATE";
        var leaseWhereFilter = !string.IsNullOrWhiteSpace(leaseExpCol)
            ? $@" AND (""{leaseExpCol}"" IS NULL OR ""{leaseExpCol}"" <= NOW())"
            : string.Empty;
        var leaseSetClause = !string.IsNullOrWhiteSpace(leaseExpCol)
            ? $@", ""{leaseExpCol}"" = NOW() + make_interval(secs => @LeaseSeconds)"
            : string.Empty;
        var renewLeaseSetClause = !string.IsNullOrWhiteSpace(leaseExpCol)
            ? $@", ""{leaseExpCol}"" = NOW() + make_interval(secs => @LeaseExtensionSeconds)"
            : string.Empty;
        var leaseResetClause = !string.IsNullOrWhiteSpace(leaseExpCol)
            ? $@", ""{leaseExpCol}"" = NULL"
            : string.Empty;

        _fetchPendingSql = $@"
            WITH batch AS (
                SELECT id, created_at
                FROM   {fullTableName}
                WHERE  (state = 0 OR state = 3)
                  AND  (deliver_at IS NULL OR deliver_at <= NOW())
                  AND  created_at >= NOW() - make_interval(secs => @MaxAgeSeconds){leaseWhereFilter}
                ORDER  BY created_at ASC, id ASC
                LIMIT  @BatchSize
                {lockClause}
            ),
            claimed AS (
                UPDATE {fullTableName} m
                SET    state = 1,
                       updated_at = NOW(),
                       fencing_token = m.fencing_token + 1,
                       ""{lockOwnerCol}"" = @OwnerId{leaseSetClause}
                FROM   batch
                WHERE  m.id = batch.id AND m.created_at = batch.created_at
                RETURNING m.id, m.type, m.payload, m.correlation_id,
                          m.causation_id, m.headers_json, m.created_at, m.processed_at,
                          m.deliver_at, m.state, m.error, m.retry_count, m.fencing_token{returningTenantColumn}
            )
            SELECT * FROM claimed
            ORDER BY created_at ASC, id ASC;";

        _claimPendingFunctionSql = !string.IsNullOrWhiteSpace(_postgreSqlOptions.ClaimPendingFunctionName)
            ? $"SELECT * FROM {FormatQualifiedFunction(_postgreSqlOptions.ClaimPendingFunctionName!, nameof(postgreSqlOptions))}(@OwnerId, @BatchSize, @LeaseSeconds);"
            : null;

        _markDispatchedSql = _options.DeleteOnDispatch
            ? $@"
            DELETE FROM {fullTableName} m
            USING unnest(@Ids, @CreatedAts, @FencingTokens) AS t(id, created_at, fencing_token)
            WHERE m.id = t.id
              AND m.created_at = t.created_at
              AND m.state = 1
              AND (m.""{lockOwnerCol}"" = @OwnerId OR m.""{lockOwnerCol}"" IS NULL)
              AND (t.fencing_token = 0 OR m.fencing_token = t.fencing_token);"
            : $@"
            UPDATE {fullTableName} m
            SET    state = 2, processed_at = NOW(), updated_at = NOW(), ""{lockOwnerCol}"" = NULL{leaseResetClause}
            FROM   unnest(@Ids, @CreatedAts, @FencingTokens) AS t(id, created_at, fencing_token)
            WHERE  m.id = t.id
              AND  m.created_at = t.created_at
              AND  m.state = 1
              AND  (m.""{lockOwnerCol}"" = @OwnerId OR m.""{lockOwnerCol}"" IS NULL)
              AND  (t.fencing_token = 0 OR m.fencing_token = t.fencing_token);";

        _completeMessageFunctionQualified = !string.IsNullOrWhiteSpace(_postgreSqlOptions.CompleteMessageFunctionName)
            ? FormatQualifiedFunction(_postgreSqlOptions.CompleteMessageFunctionName!, nameof(postgreSqlOptions))
            : null;

        _completeBatchFunctionSql = !string.IsNullOrWhiteSpace(_postgreSqlOptions.CompleteMessagesBatchFunctionName)
            ? $"SELECT {FormatQualifiedFunction(_postgreSqlOptions.CompleteMessagesBatchFunctionName!, nameof(postgreSqlOptions))}(@OwnerId, @Ids, @CreatedAts, @DeleteOnDispatch);"
            : null;

        _markFailedSql = $@"
            UPDATE {fullTableName} m
            SET    state = @State,
                   updated_at = NOW(),
                   deliver_at = CASE WHEN @State = 3 THEN NOW() + LEAST((2^LEAST(retry_count, 11)::bigint * 10), @MaxBackoffSeconds::bigint) * INTERVAL '1 second' ELSE deliver_at END,
                   error  = @Error,
                   retry_count = retry_count + 1,
                   ""{lockOwnerCol}"" = NULL{leaseResetClause}
            FROM   unnest(@Ids, @CreatedAts, @FencingTokens) AS t(id, created_at, fencing_token)
            WHERE  m.id = t.id
              AND  m.created_at = t.created_at
              AND  m.state = 1
              AND  (m.""{lockOwnerCol}"" = @OwnerId OR m.""{lockOwnerCol}"" IS NULL)
              AND  (t.fencing_token = 0 OR m.fencing_token = t.fencing_token);";

        _renewLeaseSql = $@"
            UPDATE {fullTableName} m
            SET    updated_at = NOW(){renewLeaseSetClause}
            FROM   unnest(@Ids, @CreatedAts, @FencingTokens) AS t(id, created_at, fencing_token)
            WHERE  m.id = t.id
              AND  m.created_at = t.created_at
              AND  m.state = 1
              AND  (m.""{lockOwnerCol}"" = @OwnerId OR m.""{lockOwnerCol}"" IS NULL)
              AND  (t.fencing_token = 0 OR m.fencing_token = t.fencing_token);";

        _releaseInFlightSql = $@"
            UPDATE {fullTableName} m
            SET    state = 0,
                   updated_at = NOW(),
                   deliver_at = COALESCE(@DeliverAt, m.deliver_at),
                   ""{lockOwnerCol}"" = NULL{leaseResetClause}
            FROM   unnest(@Ids, @CreatedAts, @FencingTokens) AS t(id, created_at, fencing_token)
            WHERE  m.id = t.id
              AND  m.created_at = t.created_at
              AND  m.state = 1
              AND  (m.""{lockOwnerCol}"" = @OwnerId OR m.""{lockOwnerCol}"" IS NULL)
              AND  (t.fencing_token = 0 OR m.fencing_token = t.fencing_token);";

        _failMessageFunctionQualified = !string.IsNullOrWhiteSpace(_postgreSqlOptions.FailMessageFunctionName)
            ? FormatQualifiedFunction(_postgreSqlOptions.FailMessageFunctionName!, nameof(postgreSqlOptions))
            : null;

        _failBatchFunctionSql = !string.IsNullOrWhiteSpace(_postgreSqlOptions.FailMessagesBatchFunctionName)
            ? $"SELECT {FormatQualifiedFunction(_postgreSqlOptions.FailMessagesBatchFunctionName!, nameof(postgreSqlOptions))}(@OwnerId, @Ids, @CreatedAts, @State, @Error, @MaxBackoffSeconds);"
            : null;

        var staleCondition = !string.IsNullOrWhiteSpace(leaseExpCol)
            ? $@"((""{leaseExpCol}"" IS NOT NULL AND ""{leaseExpCol}"" <= NOW()) OR updated_at < NOW() - make_interval(secs => @StaleSeconds))"
            : "updated_at < NOW() - make_interval(secs => @StaleSeconds)";

        _reclaimSql = $@"
            WITH stale AS (
                SELECT id, created_at
                FROM   {fullTableName}
                WHERE  state = 1
                  AND  {staleCondition}
                LIMIT  @ReclaimLimit
                FOR    UPDATE SKIP LOCKED
            ),
            reclaimed AS (
                UPDATE {fullTableName} m
                SET    state = CASE
                           WHEN m.retry_count + 1 >= @MaxRetryCount THEN 4
                           ELSE 0
                       END,
                       updated_at = NOW(),
                       ""{lockOwnerCol}"" = NULL{leaseResetClause},
                       retry_count = m.retry_count + 1,
                       error = CASE
                           WHEN m.retry_count + 1 >= @MaxRetryCount THEN 'Dead-lettered: Maximum retry limit exceeded during lease reclamation (poison message).'
                           ELSE m.error
                       END
                FROM   stale
                WHERE  m.id = stale.id AND m.created_at = stale.created_at
                RETURNING m.id, m.state
            )
            SELECT COUNT(*) FROM reclaimed;";

        _reclaimFunctionSql = !string.IsNullOrWhiteSpace(_postgreSqlOptions.ReclaimStaleFunctionName)
            ? $"SELECT {FormatQualifiedFunction(_postgreSqlOptions.ReclaimStaleFunctionName!, nameof(postgreSqlOptions))}(@StaleSeconds, @MaxAgeDays, @ReclaimLimit, @MaxRetryCount);"
            : null;

        _pendingCountSql = _options.DeleteOnDispatch
            ? $@"
            WITH estimate AS (
                SELECT COALESCE(SUM(n_live_tup), 0) AS cnt
                FROM pg_stat_user_tables
                WHERE schemaname = @Schema
                  AND (relname = @Table OR (relname LIKE @TablePrefix AND relname NOT LIKE '%_dead_letters%'))
            )
            SELECT CASE
                WHEN (SELECT cnt FROM estimate) >= @Threshold THEN (SELECT cnt FROM estimate)
                ELSE (SELECT COUNT(*) FROM {fullTableName} WHERE state IN (0, 3))
            END;"
            : $"SELECT COUNT(*) FROM {fullTableName} WHERE state IN (0, 3);";

        _pendingCountFunctionSql = !string.IsNullOrWhiteSpace(_postgreSqlOptions.GetPendingCountFunctionName)
            ? $"SELECT {FormatQualifiedFunction(_postgreSqlOptions.GetPendingCountFunctionName!, nameof(postgreSqlOptions))}();"
            : null;

        _insertBulkSql = $"COPY {fullTableName} (id, type, payload, correlation_id, causation_id, headers_json, state, created_at, updated_at, deliver_at, retry_count{insertTenantColumn}) FROM STDIN (FORMAT BINARY)";

        _purgeDispatchedSql = $@"
            WITH to_purge AS (
                SELECT id, created_at
                FROM   {fullTableName}
                WHERE  state = 2
                  AND  (processed_at < @Cutoff OR (processed_at IS NULL AND updated_at < @Cutoff))
                ORDER  BY created_at ASC
                LIMIT  @BatchSize
            )
            DELETE FROM {fullTableName} m
            USING to_purge
            WHERE m.id = to_purge.id AND m.created_at = to_purge.created_at;";
    }

    private static string FormatQualifiedFunction(string qualifiedName, string paramName)
    {
        var trimmed = qualifiedName.Trim();
        var dotIdx = trimmed.IndexOf('.', StringComparison.Ordinal);
        if (dotIdx <= 0)
        {
            if (!SchemaNameRegex().IsMatch(trimmed))
            {
                throw new ArgumentException($"Stored function name '{qualifiedName}' contains invalid characters.", paramName);
            }

            return $@"""{trimmed}""";
        }

        var fnSchema = trimmed[..dotIdx];
        var fnName = trimmed[(dotIdx + 1)..];
        if (!SchemaNameRegex().IsMatch(fnSchema) || !SchemaNameRegex().IsMatch(fnName))
        {
            throw new ArgumentException($"Schema-qualified stored function name '{qualifiedName}' contains invalid characters.", paramName);
        }

        return $@"""{fnSchema}"".""{fnName}""";
    }

    private NpgsqlParameter CreateOwnerParameter(string name = "OwnerId") =>
        _postgreSqlOptions.LockOwnerColumnIsText
            ? new NpgsqlParameter(name, NpgsqlDbType.Varchar) { Value = _ownerIdText }
            : new NpgsqlParameter(name, NpgsqlDbType.Uuid) { Value = _instanceId };

    private NpgsqlParameter CreatePositionalOwnerParameter() =>
        _postgreSqlOptions.LockOwnerColumnIsText
            ? new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Varchar, Value = _ownerIdText }
            : new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = _instanceId };

    /// <inheritdoc/>
    public async ValueTask InsertAsync(
        OutboxMessage record,
        IOutboxTransactionContext transaction,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(record);
        var (conn, npgsqlTx) = ValidateTransaction(transaction);
        await using var cmd = CreateCommand(_insertSql, conn, npgsqlTx);

        var payloadArray = record.Payload.ToByteArray();
        var headersArray = record.Headers.IsEmpty ? "{}"u8.ToArray() : record.Headers.ToByteArray();
        var payloadDbType = _postgreSqlOptions.UseBinaryPayload ? NpgsqlDbType.Bytea : NpgsqlDbType.Jsonb;

        cmd.Parameters.Add(new NpgsqlParameter("Id", NpgsqlDbType.Uuid) { Value = record.Id });
        cmd.Parameters.Add(new NpgsqlParameter("MessageType", NpgsqlDbType.Varchar) { Value = record.MessageType });
        cmd.Parameters.Add(new NpgsqlParameter("Payload", payloadDbType) { Value = payloadArray });
        cmd.Parameters.Add(new NpgsqlParameter("CorrelationId", NpgsqlDbType.Varchar) { Value = record.CorrelationId ?? (object)DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("CausationId", NpgsqlDbType.Varchar) { Value = record.CausationId ?? (object)DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("HeadersJson", NpgsqlDbType.Jsonb) { Value = headersArray });
        cmd.Parameters.Add(new NpgsqlParameter("CreatedAt", NpgsqlDbType.TimestampTz) { Value = record.CreatedAt });
        cmd.Parameters.Add(new NpgsqlParameter("DeliverAt", NpgsqlDbType.TimestampTz) { Value = record.DeliverAt.HasValue ? (object)record.DeliverAt.Value : DBNull.Value });

        if (_postgreSqlOptions.EnableTenantColumn)
        {
            var rawTenantOrCompany = ResolveTenantColumnValue(record);
            if (_postgreSqlOptions.TenantColumnIsUuid)
            {
                cmd.Parameters.Add(new NpgsqlParameter("TenantId", NpgsqlDbType.Uuid)
                {
                    Value = !string.IsNullOrWhiteSpace(rawTenantOrCompany) && Guid.TryParse(rawTenantOrCompany, out var tenantUuid)
                        ? tenantUuid
                        : DBNull.Value
                });
            }
            else
            {
                cmd.Parameters.Add(new NpgsqlParameter("TenantId", NpgsqlDbType.Varchar)
                {
                    Value = rawTenantOrCompany ?? (object)DBNull.Value
                });
            }
        }

        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask InsertBatchAsync(
        ReadOnlyMemory<OutboxMessage> records,
        IOutboxTransactionContext transaction,
        CancellationToken cancellationToken = default)
    {
        if (records.IsEmpty) return;

        var (conn, npgsqlTx) = ValidateTransaction(transaction);
        await using var cmd = CreateCommand(_insertBatchSql, conn, npgsqlTx);

        var span = records.Span;
        int count = records.Length;

        var ids = new Guid[count];
        var types = new string[count];
        var payloads = new byte[count][];
        var correlationIds = new string?[count];
        var causationIds = new string?[count];
        var headers = new byte[count][];
        var createdAts = new DateTimeOffset[count];
        var deliverAts = new DateTimeOffset?[count];
        var tenantStrings = _postgreSqlOptions.EnableTenantColumn && !_postgreSqlOptions.TenantColumnIsUuid ? new string?[count] : null;
        var tenantUuids = _postgreSqlOptions.EnableTenantColumn && _postgreSqlOptions.TenantColumnIsUuid ? new Guid?[count] : null;

        for (int i = 0; i < count; i++)
        {
            var record = span[i];
            ids[i] = record.Id;
            types[i] = record.MessageType;
            payloads[i] = record.Payload.ToByteArray();
            correlationIds[i] = record.CorrelationId;
            causationIds[i] = record.CausationId;
            headers[i] = record.Headers.IsEmpty ? "{}"u8.ToArray() : record.Headers.ToByteArray();
            createdAts[i] = record.CreatedAt;
            deliverAts[i] = record.DeliverAt;

            var rawTenantOrCompany = ResolveTenantColumnValue(record);
            if (tenantStrings is not null)
            {
                tenantStrings[i] = rawTenantOrCompany;
            }
            else if (tenantUuids is not null && !string.IsNullOrWhiteSpace(rawTenantOrCompany) && Guid.TryParse(rawTenantOrCompany, out var parsedUuid))
            {
                tenantUuids[i] = parsedUuid;
            }
        }

        var payloadArrayDbType = _postgreSqlOptions.UseBinaryPayload
            ? (NpgsqlDbType.Array | NpgsqlDbType.Bytea)
            : (NpgsqlDbType.Array | NpgsqlDbType.Jsonb);

        cmd.Parameters.Add(new NpgsqlParameter("Ids", NpgsqlDbType.Array | NpgsqlDbType.Uuid) { Value = ids });
        cmd.Parameters.Add(new NpgsqlParameter("Types", NpgsqlDbType.Array | NpgsqlDbType.Varchar) { Value = types });
        cmd.Parameters.Add(new NpgsqlParameter("Payloads", payloadArrayDbType) { Value = payloads });
        cmd.Parameters.Add(new NpgsqlParameter("CorrelationIds", NpgsqlDbType.Array | NpgsqlDbType.Varchar) { Value = correlationIds });
        cmd.Parameters.Add(new NpgsqlParameter("CausationIds", NpgsqlDbType.Array | NpgsqlDbType.Varchar) { Value = causationIds });
        cmd.Parameters.Add(new NpgsqlParameter("Headers", NpgsqlDbType.Array | NpgsqlDbType.Jsonb) { Value = headers });
        cmd.Parameters.Add(new NpgsqlParameter("CreatedAts", NpgsqlDbType.Array | NpgsqlDbType.TimestampTz) { Value = createdAts });
        cmd.Parameters.Add(new NpgsqlParameter("DeliverAts", NpgsqlDbType.Array | NpgsqlDbType.TimestampTz) { Value = deliverAts });

        if (tenantStrings is not null)
        {
            cmd.Parameters.Add(new NpgsqlParameter("TenantIds", NpgsqlDbType.Array | NpgsqlDbType.Varchar) { Value = tenantStrings });
        }
        else if (tenantUuids is not null)
        {
            cmd.Parameters.Add(new NpgsqlParameter("TenantIds", NpgsqlDbType.Array | NpgsqlDbType.Uuid) { Value = tenantUuids });
        }

        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Bulk-imports messages using PostgreSQL <c>COPY FROM STDIN (FORMAT BINARY)</c> outside an explicit caller transaction.
    /// </summary>
    /// <param name="records">The outbox messages to import.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous bulk import operation.</returns>
    public async Task InsertBulkAsync(
        IReadOnlyList<OutboxMessage> records,
        CancellationToken cancellationToken = default)
    {
        if (records.Count == 0) return;

        await using var conn = await _openConnectionAsync(cancellationToken).ConfigureAwait(false);
        await WriteBinaryImportAsync(conn, records, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Inserts a batch of outbox messages using PostgreSQL <c>COPY FROM STDIN (FORMAT BINARY)</c> enlisted in the specified transaction.
    /// </summary>
    /// <param name="records">The outbox messages to import.</param>
    /// <param name="transaction">The active PostgreSQL transaction context in which the import executes.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous bulk import operation.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="transaction"/> does not wrap a valid active PostgreSQL connection and transaction.</exception>
    public async Task InsertBulkAsync(
        IReadOnlyList<OutboxMessage> records,
        IOutboxTransactionContext transaction,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        if (records.Count == 0) return;

        var (conn, _) = ValidateTransaction(transaction);
        await WriteBinaryImportAsync(conn, records, cancellationToken).ConfigureAwait(false);
    }

    private async Task WriteBinaryImportAsync(
        DbConnection conn,
        IReadOnlyList<OutboxMessage> records,
        CancellationToken cancellationToken)
    {
        if (_binaryImportHandler is not null)
        {
            await _binaryImportHandler(conn, records, _insertBulkSql, cancellationToken).ConfigureAwait(false);
            return;
        }

        if (conn is not NpgsqlConnection npgsqlConn)
        {
            throw new InvalidOperationException("Binary COPY import requires an NpgsqlConnection.");
        }

        var payloadDbType = _postgreSqlOptions.UseBinaryPayload ? NpgsqlDbType.Bytea : NpgsqlDbType.Jsonb;
        await using var writer = await npgsqlConn.BeginBinaryImportAsync(_insertBulkSql, cancellationToken).ConfigureAwait(false);

        await WriteBinaryImportRowsAsync(
            records,
            _postgreSqlOptions,
            payloadDbType,
            ResolveTenantColumnValue,
            writer.StartRowAsync,
            (val, dbType, ct) => writer.WriteAsync(val, dbType, ct),
            writer.WriteNullAsync,
            cancellationToken).ConfigureAwait(false);

        await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
    }

    internal static async Task WriteBinaryImportRowsAsync(
        IReadOnlyList<OutboxMessage> records,
        PostgreSqlStorageOptions postgreSqlOptions,
        NpgsqlDbType payloadDbType,
        Func<OutboxMessage, string?> resolveTenantColumnValue,
        Func<CancellationToken, Task> startRowAsync,
        Func<object, NpgsqlDbType, CancellationToken, Task> writeTypedAsync,
        Func<CancellationToken, Task> writeNullAsync,
        CancellationToken cancellationToken)
    {
        for (int i = 0; i < records.Count; i++)
        {
            var record = records[i];
            await startRowAsync(cancellationToken).ConfigureAwait(false);
            await writeTypedAsync(record.Id, NpgsqlDbType.Uuid, cancellationToken).ConfigureAwait(false);
            await writeTypedAsync(record.MessageType, NpgsqlDbType.Varchar, cancellationToken).ConfigureAwait(false);
            await writeTypedAsync(record.Payload.ToByteArray(), payloadDbType, cancellationToken).ConfigureAwait(false);

            if (record.CorrelationId != null)
                await writeTypedAsync(record.CorrelationId, NpgsqlDbType.Varchar, cancellationToken).ConfigureAwait(false);
            else
                await writeNullAsync(cancellationToken).ConfigureAwait(false);

            if (record.CausationId != null)
                await writeTypedAsync(record.CausationId, NpgsqlDbType.Varchar, cancellationToken).ConfigureAwait(false);
            else
                await writeNullAsync(cancellationToken).ConfigureAwait(false);

            var headersBytes = record.Headers.IsEmpty ? "{}"u8.ToArray() : record.Headers.ToByteArray();
            await writeTypedAsync(headersBytes, NpgsqlDbType.Jsonb, cancellationToken).ConfigureAwait(false);
            await writeTypedAsync(0, NpgsqlDbType.Integer, cancellationToken).ConfigureAwait(false);
            await writeTypedAsync(record.CreatedAt, NpgsqlDbType.TimestampTz, cancellationToken).ConfigureAwait(false);
            await writeTypedAsync(record.CreatedAt, NpgsqlDbType.TimestampTz, cancellationToken).ConfigureAwait(false);

            if (record.DeliverAt.HasValue)
                await writeTypedAsync(record.DeliverAt.Value, NpgsqlDbType.TimestampTz, cancellationToken).ConfigureAwait(false);
            else
                await writeNullAsync(cancellationToken).ConfigureAwait(false);

            await writeTypedAsync(0, NpgsqlDbType.Integer, cancellationToken).ConfigureAwait(false);

            if (postgreSqlOptions.EnableTenantColumn)
            {
                var rawTenantOrCompany = resolveTenantColumnValue(record);
                if (postgreSqlOptions.TenantColumnIsUuid)
                {
                    if (!string.IsNullOrWhiteSpace(rawTenantOrCompany) && Guid.TryParse(rawTenantOrCompany, out var tenantUuid))
                        await writeTypedAsync(tenantUuid, NpgsqlDbType.Uuid, cancellationToken).ConfigureAwait(false);
                    else
                        await writeNullAsync(cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    if (!string.IsNullOrWhiteSpace(rawTenantOrCompany))
                        await writeTypedAsync(rawTenantOrCompany, NpgsqlDbType.Varchar, cancellationToken).ConfigureAwait(false);
                    else
                        await writeNullAsync(cancellationToken).ConfigureAwait(false);
                }
            }
        }
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<OutboxMessage>> FetchPendingAsync(
        int batchSize,
        CancellationToken cancellationToken = default)
    {
        await using var conn = await _openConnectionAsync(cancellationToken).ConfigureAwait(false);

        if (_postgreSqlOptions.CustomClaimPendingCallback is not null && conn is NpgsqlConnection customConn)
        {
            return await _postgreSqlOptions.CustomClaimPendingCallback(
                customConn,
                _ownerIdText,
                batchSize,
                _postgreSqlOptions.LeaseDuration,
                cancellationToken).ConfigureAwait(false);
        }

        if (_claimPendingFunctionSql is not null)
        {
            await using var fnCmd = CreateCommand(_claimPendingFunctionSql, conn, tx: null);
            fnCmd.Parameters.Add(CreateOwnerParameter());
            fnCmd.Parameters.Add(new NpgsqlParameter("BatchSize", NpgsqlDbType.Integer) { Value = batchSize });
            fnCmd.Parameters.Add(new NpgsqlParameter("LeaseSeconds", NpgsqlDbType.Integer) { Value = _leaseSeconds });

            await using var fnReader = await fnCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            return await ReadMessagesFromReaderAsync(fnReader, batchSize, fallbackTenantId: null, cancellationToken).ConfigureAwait(false);
        }

        DbTransaction? workerTx = null;
        if (_postgreSqlOptions.WorkerSessionContextCallback is not null)
        {
            workerTx = await conn.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            if (conn is NpgsqlConnection npgsqlConn && workerTx is NpgsqlTransaction npgsqlTx)
            {
                await _postgreSqlOptions.WorkerSessionContextCallback(npgsqlConn, npgsqlTx, cancellationToken).ConfigureAwait(false);
            }
        }

        try
        {
            await using var cmd = CreateCommand(_fetchPendingSql, conn, workerTx);
            cmd.Parameters.Add(new NpgsqlParameter("BatchSize", NpgsqlDbType.Integer) { Value = batchSize });
            cmd.Parameters.Add(CreateOwnerParameter());
            cmd.Parameters.Add(new NpgsqlParameter("MaxAgeSeconds", NpgsqlDbType.Double) { Value = Math.Max(1.0, _options.MaxMessageAge.TotalSeconds) });
            if (!string.IsNullOrWhiteSpace(_postgreSqlOptions.LeaseExpirationColumnName))
            {
                cmd.Parameters.Add(new NpgsqlParameter("LeaseSeconds", NpgsqlDbType.Integer) { Value = _leaseSeconds });
            }

            List<OutboxMessage> list;
            await using (var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
            {
                list = await ReadMessagesFromReaderAsync(reader, batchSize, fallbackTenantId: null, cancellationToken).ConfigureAwait(false);
            }

            if (workerTx is not null)
            {
                await workerTx.CommitAsync(cancellationToken).ConfigureAwait(false);
            }

            return list;
        }
        catch
        {
            if (workerTx is not null)
            {
                await workerTx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            }

            throw;
        }
        finally
        {
            if (workerTx is not null)
            {
                await workerTx.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Applies or resets the primary and any additional configured tenant session context parameters
    /// on the specified database connection and optional transaction using PostgreSQL <c>set_config</c>.
    /// </summary>
    /// <param name="connection">The database connection on which session context parameters are applied.</param>
    /// <param name="tenantId">The tenant identifier value, or <see langword="null"/> or white space to clear the setting.</param>
    /// <param name="isLocal"><see langword="true"/> to scope the setting to <paramref name="transaction"/>; <see langword="false"/> for session-wide scope.</param>
    /// <param name="transaction">The active database transaction required when <paramref name="isLocal"/> is <see langword="true"/>.</param>
    /// <param name="options">Optional PostgreSQL storage options specifying the session setting names.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) session configuration operation.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="connection"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">A configured session setting name in <paramref name="options"/> contains invalid characters.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="isLocal"/> is <see langword="true"/> and <paramref name="transaction"/> is <see langword="null"/>.</exception>
    public static ValueTask ApplyTenantSessionContextAsync(
        IDbConnection connection,
        string? tenantId,
        bool isLocal = true,
        IDbTransaction? transaction = null,
        PostgreSqlStorageOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        return PostgreSqlSessionContext.ApplyTenantSessionContextCoreAsync(
            connection,
            tenantId,
            isLocal,
            transaction,
            options ?? new PostgreSqlStorageOptions(),
            cancellationToken);
    }

    /// <summary>
    /// Fetches pending messages for processing while setting the PostgreSQL session context inside a transaction
    /// to enforce Row-Level Security (RLS) policies safely.
    /// </summary>
    /// <param name="batchSize">The maximum number of pending messages to claim in the batch.</param>
    /// <param name="tenantId">The non-empty tenant identifier applied to the transaction-local session context.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask{TResult}"/> representing the asynchronous claim operation. The result contains the claimed pending messages.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="tenantId"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="tenantId"/> is empty or consists only of white-space characters.</exception>
    public async ValueTask<IReadOnlyList<OutboxMessage>> FetchPendingWithTenantContextAsync(
        int batchSize,
        string tenantId,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);

        await using var conn = await _openConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            await PostgreSqlSessionContext.ApplyTenantSessionContextCoreAsync(
                conn,
                tenantId,
                isLocal: true,
                transaction: tx,
                _postgreSqlOptions,
                cancellationToken).ConfigureAwait(false);

            await using var cmd = CreateCommand(_fetchPendingSql, conn, tx);
            cmd.Parameters.Add(new NpgsqlParameter("BatchSize", NpgsqlDbType.Integer) { Value = batchSize });
            cmd.Parameters.Add(CreateOwnerParameter());
            cmd.Parameters.Add(new NpgsqlParameter("MaxAgeSeconds", NpgsqlDbType.Double) { Value = Math.Max(1.0, _options.MaxMessageAge.TotalSeconds) });
            if (!string.IsNullOrWhiteSpace(_postgreSqlOptions.LeaseExpirationColumnName))
            {
                cmd.Parameters.Add(new NpgsqlParameter("LeaseSeconds", NpgsqlDbType.Integer) { Value = _leaseSeconds });
            }

            List<OutboxMessage> list;
            await using (var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
            {
                list = await ReadMessagesFromReaderAsync(reader, batchSize, fallbackTenantId: tenantId, cancellationToken).ConfigureAwait(false);
            }

            await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
            return list;
        }
        catch
        {
            await tx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            throw;
        }
    }

    private async Task<List<OutboxMessage>> ReadMessagesFromReaderAsync(
        DbDataReader reader,
        int capacityHint,
        string? fallbackTenantId,
        CancellationToken cancellationToken)
    {
        var list = new List<OutboxMessage>(Math.Max(1, capacityHint));

        int idOrd = TryGetOrdinal(reader, "id");
        int typeOrd = TryGetOrdinal(reader, "type");
        int payloadOrd = TryGetOrdinal(reader, "payload");
        int correlationIdOrd = TryGetOrdinal(reader, "correlation_id");
        int causationIdOrd = TryGetOrdinal(reader, "causation_id");
        int headersJsonOrd = TryGetOrdinal(reader, "headers_json");
        if (headersJsonOrd < 0) headersJsonOrd = TryGetOrdinal(reader, "headers");
        int createdAtOrd = TryGetOrdinal(reader, "created_at");
        if (createdAtOrd < 0) createdAtOrd = TryGetOrdinal(reader, "occurred_at");
        int processedAtOrd = TryGetOrdinal(reader, "processed_at");
        int deliverAtOrd = TryGetOrdinal(reader, "deliver_at");
        int stateOrd = TryGetOrdinal(reader, "state");
        int errorOrd = TryGetOrdinal(reader, "error");
        int retryCountOrd = TryGetOrdinal(reader, "retry_count");
        int fencingTokenOrd = TryGetOrdinal(reader, "fencing_token");
        int configuredTenantColOrd = _postgreSqlOptions.EnableTenantColumn
            ? TryGetOrdinal(reader, _postgreSqlOptions.TenantColumnName)
            : TryGetOrdinal(reader, "company_id");
        int explicitTenantIdOrd = TryGetOrdinal(reader, "tenant_id");
        int explicitCompanyIdOrd = TryGetOrdinal(reader, "company_id");

        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            var id = reader.GetGuid(idOrd);
            var messageType = reader.GetString(typeOrd);
            var payload = payloadOrd < 0 || reader.IsDBNull(payloadOrd)
                ? "{}"u8.ToArray()
                : reader.GetFieldValue<byte[]>(payloadOrd);

            var correlationId = correlationIdOrd < 0 || reader.IsDBNull(correlationIdOrd) ? null : reader.GetString(correlationIdOrd);
            var causationId = causationIdOrd < 0 || reader.IsDBNull(causationIdOrd) ? null : reader.GetString(causationIdOrd);
            var headersJson = headersJsonOrd < 0 || reader.IsDBNull(headersJsonOrd)
                ? "{}"u8.ToArray()
                : reader.GetFieldValue<byte[]>(headersJsonOrd);
            var createdAt = createdAtOrd >= 0 && !reader.IsDBNull(createdAtOrd)
                ? reader.GetFieldValue<DateTimeOffset>(createdAtOrd)
                : DateTimeOffset.UtcNow;
            var processedAt = processedAtOrd < 0 || reader.IsDBNull(processedAtOrd)
                ? (DateTimeOffset?)null
                : reader.GetFieldValue<DateTimeOffset>(processedAtOrd);
            var deliverAt = deliverAtOrd < 0 || reader.IsDBNull(deliverAtOrd)
                ? (DateTimeOffset?)null
                : reader.GetFieldValue<DateTimeOffset>(deliverAtOrd);
            var state = stateOrd >= 0 && !reader.IsDBNull(stateOrd) ? reader.GetInt32(stateOrd) : 1;

            if (!IsValidFetchedState(state))
            {
                continue;
            }

            var error = errorOrd < 0 || reader.IsDBNull(errorOrd) ? null : reader.GetString(errorOrd);
            var retryCount = retryCountOrd >= 0 && !reader.IsDBNull(retryCountOrd) ? reader.GetInt32(retryCountOrd) : 0;
            var fencingToken = fencingTokenOrd >= 0 && !reader.IsDBNull(fencingTokenOrd)
                ? Convert.ToInt64(reader.GetValue(fencingTokenOrd), CultureInfo.InvariantCulture)
                : 0L;

            var dbConfiguredTenantVal = configuredTenantColOrd >= 0 && !reader.IsDBNull(configuredTenantColOrd)
                ? reader.GetValue(configuredTenantColOrd)?.ToString()
                : null;
            var dbExplicitTenantVal = explicitTenantIdOrd >= 0 && !reader.IsDBNull(explicitTenantIdOrd)
                ? reader.GetValue(explicitTenantIdOrd)?.ToString()
                : null;
            var dbExplicitCompanyVal = explicitCompanyIdOrd >= 0 && !reader.IsDBNull(explicitCompanyIdOrd)
                ? reader.GetValue(explicitCompanyIdOrd)?.ToString()
                : null;

            TryExtractTenantAndCompanyFromHeadersJson(headersJson, out var headerTenantId, out var headerCompanyId);

            var resolvedCompanyId = dbExplicitCompanyVal ?? headerCompanyId ?? (string.Equals(_postgreSqlOptions.TenantColumnName, "company_id", StringComparison.OrdinalIgnoreCase) ? dbConfiguredTenantVal : null);
            var resolvedTenantId = dbExplicitTenantVal ?? headerTenantId ?? dbConfiguredTenantVal ?? resolvedCompanyId ?? fallbackTenantId;

            list.Add(new OutboxMessage(
                Id: id,
                MessageType: messageType,
                Payload: payload,
                CorrelationId: correlationId,
                CausationId: causationId,
                Headers: headersJson,
                CreatedAt: createdAt,
                ProcessedAt: processedAt,
                DeliverAt: deliverAt,
                Status: (OutboxMessageStatus)state,
                RetryCount: retryCount,
                Error: error
            )
            {
                TenantId = resolvedTenantId,
                CompanyId = resolvedCompanyId,
                FencingToken = fencingToken
            });
        }

        return list;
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

    private static void TryExtractTenantAndCompanyFromHeadersJson(
        byte[] headersJson,
        out string? tenantId,
        out string? companyId)
    {
        tenantId = null;
        companyId = null;
        if (headersJson.Length <= 2)
        {
            return;
        }

        try
        {
            var reader = new Utf8JsonReader(headersJson);
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            {
                return;
            }

            while (reader.Read() && reader.TokenType != JsonTokenType.EndObject)
            {
                if (reader.TokenType != JsonTokenType.PropertyName)
                {
                    continue;
                }

                var key = reader.GetString();
                if (!reader.Read())
                {
                    break;
                }

                if (reader.TokenType == JsonTokenType.String)
                {
                    var val = reader.GetString();
                    if (tenantId is null &&
                        (string.Equals(key, "x-tenant-id", StringComparison.OrdinalIgnoreCase) ||
                         string.Equals(key, "tenant-id", StringComparison.OrdinalIgnoreCase)))
                    {
                        tenantId = val;
                    }
                    else if (companyId is null &&
                             (string.Equals(key, "x-company-id", StringComparison.OrdinalIgnoreCase) ||
                              string.Equals(key, "company-id", StringComparison.OrdinalIgnoreCase) ||
                              string.Equals(key, "companyid", StringComparison.OrdinalIgnoreCase) ||
                              string.Equals(key, "app.current_company_id", StringComparison.OrdinalIgnoreCase)))
                    {
                        companyId = val;
                    }
                }
                else if (reader.TokenType is JsonTokenType.StartObject or JsonTokenType.StartArray)
                {
                    reader.Skip();
                }
            }
        }
        catch
        {
            // Ignore malformed headers JSON during early metadata extraction
        }
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
    private static bool IsValidFetchedState(int state) => state is 0 or 1 or 2 or 3 or 4;

    /// <inheritdoc/>
    public async ValueTask MarkAsDispatchedAsync(
        IReadOnlyList<OutboxMessage> messages,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0) return;

        await using var conn = await _openConnectionAsync(cancellationToken).ConfigureAwait(false);

        if (_postgreSqlOptions.CustomMarkDispatchedCallback is not null && conn is NpgsqlConnection customDispatchedConn)
        {
            await _postgreSqlOptions.CustomMarkDispatchedCallback(customDispatchedConn, _ownerIdText, messages, cancellationToken).ConfigureAwait(false);
            return;
        }

        if (_completeMessageFunctionQualified is not null)
        {
            await using var batch = conn.CreateBatch();
            var sql = $"SELECT {_completeMessageFunctionQualified}($1, $2, $3, $4);";
            for (int i = 0; i < messages.Count; i++)
            {
                var batchCmd = new NpgsqlBatchCommand(sql);
                batchCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = messages[i].Id });
                batchCmd.Parameters.Add(CreatePositionalOwnerParameter());
                batchCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Boolean, Value = _options.DeleteOnDispatch });
                batchCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = messages[i].FencingToken });
                batch.BatchCommands.Add(batchCmd);
            }

            await batch.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        int capacity = messages.Count;
        using var idList = new PooledList<Guid>(capacity);
        using var createdAtList = new PooledList<DateTimeOffset>(capacity);
        using var fencingTokenList = new PooledList<long>(capacity);
        for (int i = 0; i < messages.Count; i++)
        {
            idList[i] = messages[i].Id;
            createdAtList[i] = messages[i].CreatedAt;
            fencingTokenList[i] = messages[i].FencingToken;
        }

        if (_completeBatchFunctionSql is not null)
        {
            await using var batchFnCmd = CreateCommand(_completeBatchFunctionSql, conn, tx: null);
            batchFnCmd.Parameters.Add(CreateOwnerParameter());
            batchFnCmd.Parameters.Add(new NpgsqlParameter("Ids", NpgsqlDbType.Array | NpgsqlDbType.Uuid) { Value = idList });
            batchFnCmd.Parameters.Add(new NpgsqlParameter("CreatedAts", NpgsqlDbType.Array | NpgsqlDbType.TimestampTz) { Value = createdAtList });
            batchFnCmd.Parameters.Add(new NpgsqlParameter("DeleteOnDispatch", NpgsqlDbType.Boolean) { Value = _options.DeleteOnDispatch });
            await batchFnCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        await ExecuteWorkerNonQueryAsync(
            conn,
            _markDispatchedSql,
            cmd =>
            {
                cmd.Parameters.Add(new NpgsqlParameter("Ids", NpgsqlDbType.Array | NpgsqlDbType.Uuid) { Value = idList });
                cmd.Parameters.Add(new NpgsqlParameter("CreatedAts", NpgsqlDbType.Array | NpgsqlDbType.TimestampTz) { Value = createdAtList });
                cmd.Parameters.Add(new NpgsqlParameter("FencingTokens", NpgsqlDbType.Array | NpgsqlDbType.Bigint) { Value = fencingTokenList });
                cmd.Parameters.Add(CreateOwnerParameter());
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask MarkAsFailedAsync(
        IReadOnlyList<OutboxMessage> messages,
        string error,
        bool isDeadLetter = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0) return;

        await using var conn = await _openConnectionAsync(cancellationToken).ConfigureAwait(false);
        var truncatedError = TruncateError(error) ?? string.Empty;

        if (_postgreSqlOptions.CustomMarkFailedCallback is not null && conn is NpgsqlConnection customFailedConn)
        {
            await _postgreSqlOptions.CustomMarkFailedCallback(customFailedConn, _ownerIdText, messages, truncatedError, isDeadLetter, cancellationToken).ConfigureAwait(false);
            return;
        }

        if (_failMessageFunctionQualified is not null)
        {
            await using var batch = conn.CreateBatch();
            var sql = $"SELECT {_failMessageFunctionQualified}($1, $2, $3, $4, $5, $6);";
            for (int i = 0; i < messages.Count; i++)
            {
                var batchCmd = new NpgsqlBatchCommand(sql);
                batchCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = messages[i].Id });
                batchCmd.Parameters.Add(CreatePositionalOwnerParameter());
                batchCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = truncatedError });
                batchCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Boolean, Value = isDeadLetter });
                batchCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = _options.MaxBackoffSeconds });
                batchCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = messages[i].FencingToken });
                batch.BatchCommands.Add(batchCmd);
            }

            await batch.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        int capacity = messages.Count;
        using var idList = new PooledList<Guid>(capacity);
        using var createdAtList = new PooledList<DateTimeOffset>(capacity);
        using var fencingTokenList = new PooledList<long>(capacity);
        for (int i = 0; i < messages.Count; i++)
        {
            idList[i] = messages[i].Id;
            createdAtList[i] = messages[i].CreatedAt;
            fencingTokenList[i] = messages[i].FencingToken;
        }

        if (_failBatchFunctionSql is not null)
        {
            await using var batchFnCmd = CreateCommand(_failBatchFunctionSql, conn, tx: null);
            batchFnCmd.Parameters.Add(CreateOwnerParameter());
            batchFnCmd.Parameters.Add(new NpgsqlParameter("Ids", NpgsqlDbType.Array | NpgsqlDbType.Uuid) { Value = idList });
            batchFnCmd.Parameters.Add(new NpgsqlParameter("CreatedAts", NpgsqlDbType.Array | NpgsqlDbType.TimestampTz) { Value = createdAtList });
            batchFnCmd.Parameters.Add(new NpgsqlParameter("State", NpgsqlDbType.Integer) { Value = isDeadLetter ? 4 : 3 });
            batchFnCmd.Parameters.Add(new NpgsqlParameter("Error", NpgsqlDbType.Text) { Value = truncatedError });
            batchFnCmd.Parameters.Add(new NpgsqlParameter("MaxBackoffSeconds", NpgsqlDbType.Integer) { Value = _options.MaxBackoffSeconds });
            await batchFnCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        await ExecuteWorkerNonQueryAsync(
            conn,
            _markFailedSql,
            cmd =>
            {
                cmd.Parameters.Add(new NpgsqlParameter("State", NpgsqlDbType.Integer) { Value = isDeadLetter ? 4 : 3 });
                cmd.Parameters.Add(CreateOwnerParameter());
                cmd.Parameters.Add(new NpgsqlParameter("Error", NpgsqlDbType.Text) { Value = (object?)TruncateError(error) ?? DBNull.Value });
                cmd.Parameters.Add(new NpgsqlParameter("Ids", NpgsqlDbType.Array | NpgsqlDbType.Uuid) { Value = idList });
                cmd.Parameters.Add(new NpgsqlParameter("CreatedAts", NpgsqlDbType.Array | NpgsqlDbType.TimestampTz) { Value = createdAtList });
                cmd.Parameters.Add(new NpgsqlParameter("FencingTokens", NpgsqlDbType.Array | NpgsqlDbType.Bigint) { Value = fencingTokenList });
                cmd.Parameters.Add(new NpgsqlParameter("MaxBackoffSeconds", NpgsqlDbType.Integer) { Value = _options.MaxBackoffSeconds });
            },
            cancellationToken).ConfigureAwait(false);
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

        await using var conn = await _openConnectionAsync(cancellationToken).ConfigureAwait(false);
        int capacity = messages.Count;
        using var idList = new PooledList<Guid>(capacity);
        using var createdAtList = new PooledList<DateTimeOffset>(capacity);
        using var fencingTokenList = new PooledList<long>(capacity);
        for (int i = 0; i < capacity; i++)
        {
            idList[i] = messages[i].Id;
            createdAtList[i] = messages[i].CreatedAt;
            fencingTokenList[i] = messages[i].FencingToken;
        }

        return await ExecuteWorkerNonQueryAsync(
            conn,
            _renewLeaseSql,
            cmd =>
            {
                cmd.Parameters.Add(new NpgsqlParameter("Ids", NpgsqlDbType.Array | NpgsqlDbType.Uuid) { Value = idList });
                cmd.Parameters.Add(new NpgsqlParameter("CreatedAts", NpgsqlDbType.Array | NpgsqlDbType.TimestampTz) { Value = createdAtList });
                cmd.Parameters.Add(new NpgsqlParameter("FencingTokens", NpgsqlDbType.Array | NpgsqlDbType.Bigint) { Value = fencingTokenList });
                cmd.Parameters.Add(CreateOwnerParameter());
                if (!string.IsNullOrWhiteSpace(_postgreSqlOptions.LeaseExpirationColumnName))
                {
                    cmd.Parameters.Add(new NpgsqlParameter("LeaseExtensionSeconds", NpgsqlDbType.Double) { Value = leaseExtension.TotalSeconds });
                }
            },
            cancellationToken).ConfigureAwait(false);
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

        await using var conn = await _openConnectionAsync(cancellationToken).ConfigureAwait(false);
        int capacity = messages.Count;
        using var idList = new PooledList<Guid>(capacity);
        using var createdAtList = new PooledList<DateTimeOffset>(capacity);
        using var fencingTokenList = new PooledList<long>(capacity);
        for (int i = 0; i < capacity; i++)
        {
            idList[i] = messages[i].Id;
            createdAtList[i] = messages[i].CreatedAt;
            fencingTokenList[i] = messages[i].FencingToken;
        }

        await ExecuteWorkerNonQueryAsync(
            conn,
            _releaseInFlightSql,
            cmd =>
            {
                cmd.Parameters.Add(new NpgsqlParameter("Ids", NpgsqlDbType.Array | NpgsqlDbType.Uuid) { Value = idList });
                cmd.Parameters.Add(new NpgsqlParameter("CreatedAts", NpgsqlDbType.Array | NpgsqlDbType.TimestampTz) { Value = createdAtList });
                cmd.Parameters.Add(new NpgsqlParameter("FencingTokens", NpgsqlDbType.Array | NpgsqlDbType.Bigint) { Value = fencingTokenList });
                cmd.Parameters.Add(new NpgsqlParameter("DeliverAt", NpgsqlDbType.TimestampTz) { Value = deliverAt.HasValue ? (object)deliverAt.Value : DBNull.Value });
                cmd.Parameters.Add(CreateOwnerParameter());
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<int> ReclaimStaleMessagesAsync(
        TimeSpan staleTimeout,
        CancellationToken cancellationToken = default)
    {
        await using var conn = await _openConnectionAsync(cancellationToken).ConfigureAwait(false);
        var sql = _reclaimFunctionSql ?? _reclaimSql;

        var scalar = await ExecuteWorkerScalarAsync(
            conn,
            sql,
            cmd =>
            {
                cmd.Parameters.Add(new NpgsqlParameter("StaleSeconds", NpgsqlDbType.Integer) { Value = (int)staleTimeout.TotalSeconds });
                if (_reclaimFunctionSql is not null)
                {
                    cmd.Parameters.Add(new NpgsqlParameter("MaxAgeDays", NpgsqlDbType.Integer) { Value = Math.Max(1, (int)Math.Ceiling(_options.MaxMessageAge.TotalDays)) });
                }

                cmd.Parameters.Add(new NpgsqlParameter("ReclaimLimit", NpgsqlDbType.Integer) { Value = _options.ReclaimBatchLimit });
                cmd.Parameters.Add(new NpgsqlParameter("MaxRetryCount", NpgsqlDbType.Integer) { Value = _options.MaxRetryCount });
            },
            useWorkerCallback: _reclaimFunctionSql is null,
            cancellationToken).ConfigureAwait(false);

        return Convert.ToInt32(scalar, CultureInfo.InvariantCulture);
    }

    /// <inheritdoc/>
    public async ValueTask<long> GetPendingCountAsync(CancellationToken cancellationToken = default)
    {
        await using var conn = await _openConnectionAsync(cancellationToken).ConfigureAwait(false);

        if (_pendingCountFunctionSql is not null)
        {
            await using var fnCmd = CreateCommand(_pendingCountFunctionSql, conn, tx: null);
            var fnRes = await fnCmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            return fnRes is null or DBNull ? 0L : Convert.ToInt64(fnRes, CultureInfo.InvariantCulture);
        }

        var result = await ExecuteWorkerScalarAsync(
            conn,
            _pendingCountSql,
            cmd =>
            {
                if (_options.DeleteOnDispatch)
                {
                    cmd.Parameters.Add(new NpgsqlParameter("Threshold", NpgsqlDbType.Bigint) { Value = (long)_options.LargeTableThreshold });
                    cmd.Parameters.Add(new NpgsqlParameter("Schema", NpgsqlDbType.Text) { Value = _options.SchemaName });
                    cmd.Parameters.Add(new NpgsqlParameter("Table", NpgsqlDbType.Text) { Value = _options.TableName });
                    cmd.Parameters.Add(new NpgsqlParameter("TablePrefix", NpgsqlDbType.Text) { Value = _options.TableName + "_%" });
                }
            },
            useWorkerCallback: true,
            cancellationToken).ConfigureAwait(false);

        return result is null or DBNull ? 0L : Convert.ToInt64(result, CultureInfo.InvariantCulture);
    }

    /// <inheritdoc/>
    public async ValueTask<OutboxMessage?> GetMessageAsync(
        Guid id,
        CancellationToken cancellationToken = default) =>
        await GetMessageCoreAsync(id, createdAtHint: null, cancellationToken).ConfigureAwait(false);

    /// <inheritdoc/>
    public async ValueTask<OutboxMessage?> GetMessageAsync(
        Guid id,
        DateTimeOffset? createdAtHint,
        CancellationToken cancellationToken = default) =>
        await GetMessageCoreAsync(id, createdAtHint, cancellationToken).ConfigureAwait(false);

    private async ValueTask<OutboxMessage?> GetMessageCoreAsync(
        Guid id,
        DateTimeOffset? createdAtHint,
        CancellationToken cancellationToken)
    {
        var fullTableName = $"\"{_options.SchemaName}\".\"{_options.TableName}\"";
        var selectTenantColumn = _postgreSqlOptions.EnableTenantColumn ? $", \"{_postgreSqlOptions.TenantColumnName}\"" : string.Empty;
        var createdFilter = createdAtHint.HasValue ? " AND created_at = @CreatedAt" : string.Empty;
        var sql = $"SELECT id, type, payload, correlation_id, causation_id, headers_json, created_at, processed_at, deliver_at, state, error, retry_count, fencing_token{selectTenantColumn} FROM {fullTableName} WHERE id = @Id{createdFilter} LIMIT 1;";

        await using var conn = await _openConnectionAsync(cancellationToken).ConfigureAwait(false);
        DbTransaction? workerTx = null;
        if (_postgreSqlOptions.WorkerSessionContextCallback is not null)
        {
            workerTx = await conn.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            if (conn is NpgsqlConnection npgsqlConn && workerTx is NpgsqlTransaction npgsqlTx)
            {
                await _postgreSqlOptions.WorkerSessionContextCallback(npgsqlConn, npgsqlTx, cancellationToken).ConfigureAwait(false);
            }
        }

        try
        {
            await using var cmd = CreateCommand(sql, conn, workerTx);
            cmd.Parameters.Add(new NpgsqlParameter("Id", NpgsqlDbType.Uuid) { Value = id });
            if (createdAtHint.HasValue)
            {
                cmd.Parameters.Add(new NpgsqlParameter("CreatedAt", NpgsqlDbType.TimestampTz) { Value = createdAtHint.Value });
            }

            List<OutboxMessage> list;
            await using (var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
            {
                list = await ReadMessagesFromReaderAsync(reader, 1, fallbackTenantId: null, cancellationToken).ConfigureAwait(false);
            }

            if (workerTx is not null)
            {
                await workerTx.CommitAsync(cancellationToken).ConfigureAwait(false);
            }

            return list.Count > 0 ? list[0] : null;
        }
        catch
        {
            if (workerTx is not null)
            {
                await workerTx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            }

            throw;
        }
        finally
        {
            if (workerTx is not null)
            {
                await workerTx.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    /// <inheritdoc/>
    public async ValueTask<int> PurgeDispatchedMessagesAsync(
        DateTimeOffset cutoff,
        int batchSize = 1000,
        CancellationToken cancellationToken = default)
    {
        if (batchSize <= 0) return 0;

        await using var conn = await _openConnectionAsync(cancellationToken).ConfigureAwait(false);
        return await ExecuteWorkerNonQueryAsync(
            conn,
            _purgeDispatchedSql,
            cmd =>
            {
                cmd.Parameters.Add(new NpgsqlParameter("Cutoff", NpgsqlDbType.TimestampTz) { Value = cutoff });
                cmd.Parameters.Add(new NpgsqlParameter("BatchSize", NpgsqlDbType.Integer) { Value = batchSize });
            },
            cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<int> ExecuteWorkerNonQueryAsync(
        DbConnection conn,
        string sql,
        Action<DbCommand> bindParameters,
        CancellationToken cancellationToken)
    {
        DbTransaction? workerTx = null;
        if (_postgreSqlOptions.WorkerSessionContextCallback is not null)
        {
            workerTx = await conn.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            if (conn is NpgsqlConnection npgsqlConn && workerTx is NpgsqlTransaction npgsqlTx)
            {
                await _postgreSqlOptions.WorkerSessionContextCallback(npgsqlConn, npgsqlTx, cancellationToken).ConfigureAwait(false);
            }
        }

        try
        {
            await using var cmd = CreateCommand(sql, conn, workerTx);
            bindParameters(cmd);
            var affected = await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);

            if (workerTx is not null)
            {
                await workerTx.CommitAsync(cancellationToken).ConfigureAwait(false);
            }

            return affected;
        }
        catch
        {
            if (workerTx is not null)
            {
                await workerTx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            }

            throw;
        }
        finally
        {
            if (workerTx is not null)
            {
                await workerTx.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private async ValueTask<object?> ExecuteWorkerScalarAsync(
        DbConnection conn,
        string sql,
        Action<DbCommand> bindParameters,
        bool useWorkerCallback,
        CancellationToken cancellationToken)
    {
        DbTransaction? workerTx = null;
        if (useWorkerCallback && _postgreSqlOptions.WorkerSessionContextCallback is not null)
        {
            workerTx = await conn.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            if (conn is NpgsqlConnection npgsqlConn && workerTx is NpgsqlTransaction npgsqlTx)
            {
                await _postgreSqlOptions.WorkerSessionContextCallback(npgsqlConn, npgsqlTx, cancellationToken).ConfigureAwait(false);
            }
        }

        try
        {
            await using var cmd = CreateCommand(sql, conn, workerTx);
            bindParameters(cmd);
            var scalar = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);

            if (workerTx is not null)
            {
                await workerTx.CommitAsync(cancellationToken).ConfigureAwait(false);
            }

            return scalar;
        }
        catch
        {
            if (workerTx is not null)
            {
                await workerTx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            }

            throw;
        }
        finally
        {
            if (workerTx is not null)
            {
                await workerTx.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private string? ResolveTenantColumnValue(OutboxMessage record) =>
        string.Equals(_postgreSqlOptions.TenantColumnName, "company_id", StringComparison.OrdinalIgnoreCase)
            ? record.CompanyId ?? record.TenantId
            : record.TenantId ?? record.CompanyId;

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

    private (DbConnection Connection, DbTransaction Transaction) ValidateTransaction(IOutboxTransactionContext transaction)
    {
        if (transaction is null)
        {
            throw new InvalidOperationException("Active database transaction is required.");
        }

        var conn = transaction.Connection as DbConnection;
        if (conn is null || (!_allowAbstractDbTypes && conn is not NpgsqlConnection))
        {
            throw new InvalidOperationException("Transaction must be associated with an NpgsqlConnection.");
        }

        var npgsqlTx = transaction.Transaction as DbTransaction;
        if (npgsqlTx is null || (!_allowAbstractDbTypes && npgsqlTx is not NpgsqlTransaction))
        {
            throw new InvalidOperationException("Active NpgsqlTransaction is required.");
        }

        if (npgsqlTx.Connection is not null && !ReferenceEquals(npgsqlTx.Connection, conn))
        {
            throw new InvalidOperationException("Transaction does not belong to the provided NpgsqlConnection.");
        }

        return (conn, npgsqlTx);
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
    private static string? TruncateError(string? error)
    {
        if (error is null || error.Length <= 4000) return error;
        const string marker = " ... [TRUNCATED] ... ";
        return string.Concat(error.AsSpan(0, 3530), marker, error.AsSpan(error.Length - 449));
    }

    [GeneratedRegex("^[a-zA-Z0-9_]+$", RegexOptions.None, 1000)]
    private static partial Regex SchemaNameRegex();

    [GeneratedRegex(@"^[a-zA-Z0-9_]+(\.[a-zA-Z0-9_]+)?\(\)$", RegexOptions.None, 1000)]
    private static partial Regex SafeZeroArgFunctionCallRegex();

    internal sealed class PooledList<T> : IList<T>, IDisposable
    {
        private T[]? _array;
        private readonly int _count;

        public PooledList(int count)
        {
            _array = System.Buffers.ArrayPool<T>.Shared.Rent(count);
            _count = count;
        }

        public T this[int index]
        {
            get
            {
                if ((uint)index >= (uint)_count) throw new ArgumentOutOfRangeException(nameof(index));
                return _array![index];
            }
            set
            {
                if ((uint)index >= (uint)_count) throw new ArgumentOutOfRangeException(nameof(index));
                _array![index] = value;
            }
        }

        public int Count => _count;
        public bool IsReadOnly => false;
        internal bool IsDisposed => _array == null;

        public void Add(T item) => throw new NotSupportedException();
        public void Clear() => throw new NotSupportedException();
        public bool Contains(T item) => throw new NotSupportedException();
        public void CopyTo(T[] array, int arrayIndex) => Array.Copy(_array!, 0, array, arrayIndex, _count);
        public IEnumerator<T> GetEnumerator()
        {
            for (int i = 0; i < _count; i++) yield return _array![i];
        }
        public int IndexOf(T item) => throw new NotSupportedException();
        public void Insert(int index, T item) => throw new NotSupportedException();
        public bool Remove(T item) => throw new NotSupportedException();
        public void RemoveAt(int index) => throw new NotSupportedException();
        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => GetEnumerator();

        public void Dispose()
        {
            if (_array != null)
            {
                System.Buffers.ArrayPool<T>.Shared.Return(_array, clearArray: true);
                _array = null;
            }
        }
    }
}
