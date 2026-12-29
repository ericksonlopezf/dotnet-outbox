// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Extensions.Options;
using Npgsql;
using NpgsqlTypes;

namespace EricksonLopez.Outbox.Storage.PostgreSql;

/// <summary>
/// Provides a multi-plane Row-Level Security (RLS)-aware PostgreSQL <see cref="IOutboxRepository"/> supporting dual <c>tenant_id</c> and <c>company_id</c>
/// isolation columns, transaction-scoped <c>set_config(..., true)</c> worker GUC initialization, and automatic 1,000-row batch chunking.
/// </summary>
public sealed partial class RlsAwarePostgreSqlOutboxStorage : IOutboxRepository
{
    [GeneratedRegex("^[a-zA-Z0-9_]+$", RegexOptions.None, 1000)]
    private static partial Regex SafeSqlIdentifierRegex();

    [GeneratedRegex("^[a-zA-Z0-9_.]+$", RegexOptions.None, 1000)]
    private static partial Regex SafeGucNameRegex();

    [GeneratedRegex(@"^[a-zA-Z0-9_]+(\.[a-zA-Z0-9_]+)?\(\)$", RegexOptions.None, 1000)]
    private static partial Regex SafeZeroArgFunctionCallRegex();

    private readonly PostgreSqlOutboxRepository _inner;
    private readonly PostgreSqlStorageOptions _storageOptions;
    private readonly bool _allowAbstractDbTypes;
    private readonly string _schema;
    private readonly string _table;
    private readonly string _dualInsertSql;
    private readonly string _workerPlaneInitSql;
    private readonly int _chunkSize;

    /// <summary>
    /// Initializes a new instance of the <see cref="RlsAwarePostgreSqlOutboxStorage"/> class.
    /// </summary>
    /// <param name="dataSource">The PostgreSQL data source.</param>
    /// <param name="runtimeOptions">Optional outbox runtime options.</param>
    /// <param name="storageOptions">Optional PostgreSQL RLS storage options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="dataSource"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">A configured SQL identifier, GUC name, or fallback function expression contains invalid characters.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><see cref="PostgreSqlStorageOptions.MaxInsertBatchChunkSize"/> is less than or equal to zero.</exception>
    [CLSCompliant(false)]
    public RlsAwarePostgreSqlOutboxStorage(
        NpgsqlDataSource dataSource,
        IOptions<OutboxRuntimeOptions>? runtimeOptions = null,
        IOptions<PostgreSqlStorageOptions>? storageOptions = null)
        : this(
            dataSource ?? throw new ArgumentNullException(nameof(dataSource)),
            connectionFactory: null,
            runtimeOptions,
            storageOptions,
            allowAbstractDbTypes: false)
    {
    }

    internal static RlsAwarePostgreSqlOutboxStorage CreateForTesting(
        Func<DbConnection> connectionFactory,
        IOptions<OutboxRuntimeOptions>? runtimeOptions = null,
        IOptions<PostgreSqlStorageOptions>? storageOptions = null)
    {
        ArgumentNullException.ThrowIfNull(connectionFactory);
        return new RlsAwarePostgreSqlOutboxStorage(
            dataSource: null,
            connectionFactory,
            runtimeOptions,
            storageOptions,
            allowAbstractDbTypes: true);
    }

    private RlsAwarePostgreSqlOutboxStorage(
        NpgsqlDataSource? dataSource,
        Func<DbConnection>? connectionFactory,
        IOptions<OutboxRuntimeOptions>? runtimeOptions,
        IOptions<PostgreSqlStorageOptions>? storageOptions,
        bool allowAbstractDbTypes)
    {
        _allowAbstractDbTypes = allowAbstractDbTypes;
        var rt = runtimeOptions?.Value ?? new OutboxRuntimeOptions();
        _storageOptions = storageOptions?.Value ?? new PostgreSqlStorageOptions
        {
            EnableTenantColumn = true,
            TenantColumnName = "tenant_id",
            TenantColumnIsUuid = true,
            EnableCompanyColumn = true,
            CompanyColumnName = "company_id",
            CompanyColumnIsUuid = true
        };

        ValidateIdentifier(rt.SchemaName, nameof(runtimeOptions));
        ValidateIdentifier(rt.TableName, nameof(runtimeOptions));
        ValidateIdentifier(_storageOptions.TenantColumnName, nameof(storageOptions));
        ValidateIdentifier(_storageOptions.CompanyColumnName, nameof(storageOptions));
        ValidateGuc(_storageOptions.PlaneSessionSettingName, nameof(storageOptions));
        ValidateGuc(_storageOptions.SessionContextSettingName, nameof(storageOptions));
        ValidateFallbackFunction(_storageOptions.TenantInsertFallbackSqlFunction, nameof(storageOptions));
        ValidateFallbackFunction(_storageOptions.CompanyInsertFallbackSqlFunction, nameof(storageOptions));

        if (_storageOptions.MaxInsertBatchChunkSize <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(storageOptions), "MaxInsertBatchChunkSize must be positive.");
        }

        _schema = rt.SchemaName;
        _table = rt.TableName;
        _chunkSize = Math.Min(_storageOptions.MaxInsertBatchChunkSize, 2000);
        _workerPlaneInitSql =
            $"SELECT set_config('{_storageOptions.PlaneSessionSettingName}', 'CONTROL', true), " +
            $"set_config('app.current_tenant_id', '', true), " +
            $"set_config('{_storageOptions.SessionContextSettingName}', '', true);";

        if (_storageOptions.WorkerSessionContextCallback is null &&
            string.IsNullOrWhiteSpace(_storageOptions.ClaimPendingFunctionName))
        {
            var initSql = _workerPlaneInitSql;
            _storageOptions.WorkerSessionContextCallback = async (conn, tx, ct) =>
            {
                await using var cmd = new NpgsqlCommand(initSql, conn, tx);
                await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            };
        }

        _inner = connectionFactory is not null
            ? PostgreSqlOutboxRepository.CreateForTesting(connectionFactory, Options.Create(rt), Options.Create(_storageOptions))
            : new PostgreSqlOutboxRepository(dataSource!, Options.Create(rt), Options.Create(_storageOptions));
        _dualInsertSql = BuildDualScopeInsertSql(_schema, _table, _storageOptions);
    }

    /// <summary>
    /// Gets the parameterized single-row SQL statement generated for dual <c>tenant_id</c> + <c>company_id</c> inserts.
    /// </summary>
    public string DualScopeInsertSql => _dualInsertSql;

    /// <summary>
    /// Gets the transaction-local (<c>is_local = true</c>) worker session GUC initialization SQL.
    /// </summary>
    public string WorkerPlaneInitSql => _workerPlaneInitSql;

    /// <summary>
    /// Gets the maximum number of rows written per chunked batch operation.
    /// </summary>
    public int MaxBatchChunkSize => _chunkSize;

    /// <summary>
    /// Generates idempotent PostgreSQL DDL enabling <c>ENABLE ROW LEVEL SECURITY</c> and <c>FORCE ROW LEVEL SECURITY</c>
    /// on an outbox table partitioned by <paramref name="tenantColumn"/> and <paramref name="companyColumn"/>.
    /// </summary>
    /// <param name="schema">The target database schema name.</param>
    /// <param name="table">The target outbox table name.</param>
    /// <param name="tenantColumn">The tenant identifier column name.</param>
    /// <param name="companyColumn">The company identifier column name.</param>
    /// <returns>Idempotent PostgreSQL DDL creating the RLS-protected outbox table and policies.</returns>
    /// <exception cref="ArgumentException">Any supplied SQL identifier (<paramref name="schema"/>, <paramref name="table"/>, <paramref name="tenantColumn"/>, or <paramref name="companyColumn"/>) is empty or contains invalid characters.</exception>
    public static string BuildRlsTableAndPolicyDdl(
        string schema = "public",
        string table = "outbox_messages",
        string tenantColumn = "tenant_id",
        string companyColumn = "company_id")
    {
        ValidateIdentifier(schema, nameof(schema));
        ValidateIdentifier(table, nameof(table));
        ValidateIdentifier(tenantColumn, nameof(tenantColumn));
        ValidateIdentifier(companyColumn, nameof(companyColumn));

        var policyPredicate = $"""
            current_setting('app.current_plane', true) = 'CONTROL'
                    OR (
                        current_setting('app.current_plane', true) IN ('TENANT', 'M2M')
                        AND ("{tenantColumn}" IS NULL OR "{tenantColumn}"::text = current_setting('app.current_tenant_id', true))
                        AND ("{companyColumn}" IS NULL OR "{companyColumn}"::text = current_setting('app.current_company_id', true))
                    )
            """;

        return $"""
            CREATE TABLE IF NOT EXISTS "{schema}"."{table}" (
                id UUID NOT NULL,
                "{tenantColumn}" UUID NULL,
                "{companyColumn}" UUID NULL,
                type VARCHAR(256) NOT NULL,
                payload JSONB NOT NULL,
                correlation_id VARCHAR(128) NULL,
                causation_id VARCHAR(128) NULL,
                headers_json JSONB NULL,
                created_at TIMESTAMPTZ NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
                processed_at TIMESTAMPTZ NULL,
                deliver_at TIMESTAMPTZ NULL,
                state INT NOT NULL DEFAULT 0,
                retry_count INT NOT NULL DEFAULT 0,
                fencing_token BIGINT NOT NULL DEFAULT 0,
                error TEXT NULL,
                locked_by VARCHAR(64) NULL,
                locked_until TIMESTAMPTZ NULL,
                PRIMARY KEY (id, created_at)
            ) WITH (fillfactor = 70);
            ALTER TABLE "{schema}"."{table}" ENABLE ROW LEVEL SECURITY;
            ALTER TABLE "{schema}"."{table}" FORCE ROW LEVEL SECURITY;
            DROP POLICY IF EXISTS "{table}_tenant_access" ON "{schema}"."{table}";
            CREATE POLICY "{table}_tenant_access" ON "{schema}"."{table}"
                AS PERMISSIVE
                FOR ALL
                USING (
                    {policyPredicate}
                )
                WITH CHECK (
                    {policyPredicate}
                );
            DROP POLICY IF EXISTS "{table}_multiplane_rls" ON "{schema}"."{table}";
            CREATE POLICY "{table}_multiplane_rls" ON "{schema}"."{table}"
                AS RESTRICTIVE
                FOR ALL
                USING (
                    {policyPredicate}
                )
                WITH CHECK (
                    {policyPredicate}
                );
            """;
    }

    /// <inheritdoc />
    public async ValueTask InsertAsync(
        OutboxMessage record,
        IOutboxTransactionContext transaction,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(record);
        if (transaction is null)
        {
            throw new InvalidOperationException("RlsAwarePostgreSqlOutboxStorage requires an active NpgsqlConnection and NpgsqlTransaction.");
        }

        if (!_storageOptions.EnableCompanyColumn)
        {
            await _inner.InsertAsync(record, transaction, cancellationToken).ConfigureAwait(false);
            return;
        }

        if (transaction.Connection is not DbConnection conn ||
            transaction.Transaction is not DbTransaction npgsqlTx ||
            (!_allowAbstractDbTypes && (conn is not NpgsqlConnection || npgsqlTx is not NpgsqlTransaction)) ||
            (npgsqlTx.Connection is not null && !ReferenceEquals(npgsqlTx.Connection, conn)))
        {
            throw new InvalidOperationException("RlsAwarePostgreSqlOutboxStorage requires an active NpgsqlConnection and NpgsqlTransaction.");
        }

        await ExecuteDualInsertCommandAsync(conn, npgsqlTx, record, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask InsertBatchAsync(
        ReadOnlyMemory<OutboxMessage> records,
        IOutboxTransactionContext transaction,
        CancellationToken cancellationToken = default)
    {
        if (records.IsEmpty)
        {
            return;
        }

        if (transaction is null)
        {
            throw new InvalidOperationException("RlsAwarePostgreSqlOutboxStorage requires an active NpgsqlConnection and NpgsqlTransaction.");
        }

        for (var offset = 0; offset < records.Length; offset += _chunkSize)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var slice = records.Slice(offset, Math.Min(_chunkSize, records.Length - offset));

            if (!_storageOptions.EnableCompanyColumn)
            {
                await _inner.InsertBatchAsync(slice, transaction, cancellationToken).ConfigureAwait(false);
                continue;
            }

            if (transaction.Connection is not DbConnection conn ||
                transaction.Transaction is not DbTransaction npgsqlTx ||
                (!_allowAbstractDbTypes && (conn is not NpgsqlConnection || npgsqlTx is not NpgsqlTransaction)) ||
                (npgsqlTx.Connection is not null && !ReferenceEquals(npgsqlTx.Connection, conn)))
            {
                throw new InvalidOperationException("RlsAwarePostgreSqlOutboxStorage requires an active NpgsqlConnection and NpgsqlTransaction.");
            }

            for (var i = 0; i < slice.Length; i++)
            {
                await ExecuteDualInsertCommandAsync(conn, npgsqlTx, slice.Span[i], cancellationToken).ConfigureAwait(false);
            }
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<OutboxMessage>> FetchPendingAsync(
        int batchSize,
        CancellationToken cancellationToken = default) =>
        _inner.FetchPendingAsync(batchSize, cancellationToken);

    /// <inheritdoc />
    public ValueTask MarkAsDispatchedAsync(
        IReadOnlyList<OutboxMessage> messages,
        CancellationToken cancellationToken = default) =>
        _inner.MarkAsDispatchedAsync(messages, cancellationToken);

    /// <inheritdoc />
    public ValueTask MarkAsFailedAsync(
        IReadOnlyList<OutboxMessage> messages,
        string error,
        bool isDeadLetter = false,
        CancellationToken cancellationToken = default) =>
        _inner.MarkAsFailedAsync(messages, error, isDeadLetter, cancellationToken);

    /// <inheritdoc />
    public ValueTask<int> ReclaimStaleMessagesAsync(
        TimeSpan staleTimeout,
        CancellationToken cancellationToken = default) =>
        _inner.ReclaimStaleMessagesAsync(staleTimeout, cancellationToken);

    /// <inheritdoc />
    public ValueTask<int> RenewLeaseAsync(
        IReadOnlyList<OutboxMessage> messages,
        TimeSpan leaseExtension,
        CancellationToken cancellationToken = default) =>
        _inner.RenewLeaseAsync(messages, leaseExtension, cancellationToken);

    /// <inheritdoc />
    public ValueTask ReleaseInFlightAsync(
        IReadOnlyList<OutboxMessage> messages,
        DateTimeOffset? deliverAt = null,
        CancellationToken cancellationToken = default) =>
        _inner.ReleaseInFlightAsync(messages, deliverAt, cancellationToken);

    /// <inheritdoc />
    public ValueTask<long> GetPendingCountAsync(CancellationToken cancellationToken = default) =>
        _inner.GetPendingCountAsync(cancellationToken);

    /// <inheritdoc />
    public ValueTask<OutboxMessage?> GetMessageAsync(
        Guid id,
        CancellationToken cancellationToken = default) =>
        _inner.GetMessageAsync(id, cancellationToken);

    /// <inheritdoc />
    public ValueTask<OutboxMessage?> GetMessageAsync(
        Guid id,
        DateTimeOffset? createdAtHint,
        CancellationToken cancellationToken = default) =>
        _inner.GetMessageAsync(id, createdAtHint, cancellationToken);

    /// <inheritdoc />
    public ValueTask<int> PurgeDispatchedMessagesAsync(
        DateTimeOffset cutoff,
        int batchSize = 1000,
        CancellationToken cancellationToken = default) =>
        _inner.PurgeDispatchedMessagesAsync(cutoff, batchSize, cancellationToken);

    private async ValueTask ExecuteDualInsertCommandAsync(
        DbConnection conn,
        DbTransaction tx,
        OutboxMessage record,
        CancellationToken ct)
    {
        var payloadDbType = _storageOptions.UseBinaryPayload ? NpgsqlDbType.Bytea : NpgsqlDbType.Jsonb;
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _dualInsertSql;
        cmd.Transaction = tx;
        cmd.Parameters.Add(new NpgsqlParameter("Id", NpgsqlDbType.Uuid) { Value = record.Id });
        cmd.Parameters.Add(new NpgsqlParameter("Type", NpgsqlDbType.Varchar) { Value = record.MessageType });
        cmd.Parameters.Add(new NpgsqlParameter("Payload", payloadDbType) { Value = record.Payload.ToArray() });
        cmd.Parameters.Add(new NpgsqlParameter("CorrelationId", NpgsqlDbType.Varchar) { Value = (object?)record.CorrelationId ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("CausationId", NpgsqlDbType.Varchar) { Value = (object?)record.CausationId ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("Headers", NpgsqlDbType.Jsonb)
        {
            Value = record.Headers.IsEmpty ? DBNull.Value : record.Headers.ToArray()
        });
        cmd.Parameters.Add(new NpgsqlParameter("CreatedAt", NpgsqlDbType.TimestampTz) { Value = record.CreatedAt });
        cmd.Parameters.Add(new NpgsqlParameter("DeliverAt", NpgsqlDbType.TimestampTz) { Value = (object?)record.DeliverAt ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("State", NpgsqlDbType.Integer) { Value = (int)record.Status });

        if (_storageOptions.EnableTenantColumn)
        {
            AddScopeParameter(cmd, "TenantId", record.TenantId, _storageOptions.TenantColumnIsUuid);
        }

        if (_storageOptions.EnableCompanyColumn)
        {
            AddScopeParameter(cmd, "CompanyId", record.CompanyId ?? record.TenantId, _storageOptions.CompanyColumnIsUuid);
        }

        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static void AddScopeParameter(DbCommand cmd, string paramName, string? rawValue, bool isUuid)
    {
        if (isUuid)
        {
            var param = new NpgsqlParameter(paramName, NpgsqlDbType.Uuid)
            {
                Value = Guid.TryParse(rawValue, out var parsed) && parsed != Guid.Empty ? parsed : DBNull.Value
            };
            cmd.Parameters.Add(param);
            return;
        }

        cmd.Parameters.Add(new NpgsqlParameter(paramName, NpgsqlDbType.Varchar)
        {
            Value = string.IsNullOrWhiteSpace(rawValue) ? DBNull.Value : rawValue
        });
    }

    private static string BuildDualScopeInsertSql(string schema, string table, PostgreSqlStorageOptions opts)
    {
        var cols = "id, type, payload, correlation_id, causation_id, headers_json, created_at, deliver_at, state";
        var vals = "@Id, @Type, @Payload, @CorrelationId, @CausationId, @Headers, @CreatedAt, @DeliverAt, @State";

        if (opts.EnableTenantColumn)
        {
            cols += $", \"{opts.TenantColumnName}\"";
            vals += string.IsNullOrWhiteSpace(opts.TenantInsertFallbackSqlFunction)
                ? ", @TenantId"
                : $", COALESCE(@TenantId, {opts.TenantInsertFallbackSqlFunction})";
        }

        if (opts.EnableCompanyColumn)
        {
            cols += $", \"{opts.CompanyColumnName}\"";
            vals += string.IsNullOrWhiteSpace(opts.CompanyInsertFallbackSqlFunction)
                ? ", @CompanyId"
                : $", COALESCE(@CompanyId, {opts.CompanyInsertFallbackSqlFunction})";
        }

        return $"INSERT INTO \"{schema}\".\"{table}\" ({cols}) VALUES ({vals}) ON CONFLICT DO NOTHING;";
    }

    private static void ValidateIdentifier(string identifier, string paramName)
    {
        if (string.IsNullOrWhiteSpace(identifier) || !SafeSqlIdentifierRegex().IsMatch(identifier))
        {
            throw new ArgumentException($"Invalid PostgreSQL identifier '{identifier}'.", paramName);
        }
    }

    private static void ValidateGuc(string gucName, string paramName)
    {
        if (string.IsNullOrWhiteSpace(gucName) || !SafeGucNameRegex().IsMatch(gucName))
        {
            throw new ArgumentException($"Invalid PostgreSQL GUC variable name '{gucName}'.", paramName);
        }
    }

    private static void ValidateFallbackFunction(string? functionExpr, string paramName)
    {
        if (!string.IsNullOrWhiteSpace(functionExpr) && !SafeZeroArgFunctionCallRegex().IsMatch(functionExpr))
        {
            throw new ArgumentException($"SQL fallback function expression '{functionExpr}' contains invalid characters.", paramName);
        }
    }
}
