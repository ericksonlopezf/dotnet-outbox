// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox.Persistence;
using Microsoft.Extensions.Options;
using Npgsql;
using NpgsqlTypes;

namespace EricksonLopez.Inbox.PostgreSql;

/// <summary>
/// Provides a PostgreSQL implementation of <see cref="IInboxStore"/> supporting atomic single-roundtrip two-phase lease-fenced
/// consumer idempotency deduplication with optional <c>tenant_id</c> / <c>company_id</c> Row-Level Security (RLS) support.
/// </summary>
public sealed partial class PostgreSqlInboxStore : IInboxStore
{
    [GeneratedRegex("^[a-zA-Z0-9_]+$", RegexOptions.None, 1000)]
    private static partial Regex SafeIdentifierRegex();

    private const int PurgeBatchSize = 5000;

    private readonly Func<CancellationToken, ValueTask<DbConnection>>? _connectionFactory;
    private readonly bool _allowAbstractDbTypes;
    private readonly PostgreSqlInboxOptions _options;
    private readonly TimeProvider? _timeProvider;
    private readonly string _claimSql;
    private readonly string _statusLookupSql;
    private readonly string _completeSql;
    private readonly string _releaseSql;
    private readonly string _existsSql;
    private readonly string _purgeSql;

    /// <summary>
    /// Initializes a new instance of the <see cref="PostgreSqlInboxStore"/> class backed by an <see cref="NpgsqlDataSource"/>.
    /// </summary>
    /// <param name="dataSource">The PostgreSQL data source.</param>
    /// <param name="options">Optional inbox configuration.</param>
    /// <param name="timeProvider">Optional time provider for lease expiration checks.</param>
    /// <exception cref="ArgumentNullException"><paramref name="dataSource"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">Any configured schema, table, tenant column, or company column name is not a valid SQL identifier.</exception>
    [CLSCompliant(false)]
    public PostgreSqlInboxStore(
        NpgsqlDataSource dataSource,
        IOptions<PostgreSqlInboxOptions>? options = null,
        TimeProvider? timeProvider = null)
        : this(options?.Value ?? new PostgreSqlInboxOptions(), dataSource ?? throw new ArgumentNullException(nameof(dataSource)), timeProvider)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="PostgreSqlInboxStore"/> class for explicit transactional <see cref="IRelationalInboxTransactionContext"/> execution.
    /// </summary>
    /// <param name="options">The inbox configuration options.</param>
    /// <param name="timeProvider">Optional time provider for lease expiration checks.</param>
    /// <exception cref="ArgumentNullException"><paramref name="options"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">Any configured schema, table, tenant column, or company column name is not a valid SQL identifier.</exception>
    public PostgreSqlInboxStore(PostgreSqlInboxOptions options, TimeProvider? timeProvider = null)
        : this(options ?? throw new ArgumentNullException(nameof(options)), dataSource: null, timeProvider)
    {
    }

    private PostgreSqlInboxStore(PostgreSqlInboxOptions options, NpgsqlDataSource? dataSource, TimeProvider? timeProvider)
        : this(
            options,
            dataSource is null ? null : (ct => OpenDataSourceConnectionAsync(dataSource, ct)),
            timeProvider,
            allowAbstractDbTypes: false)
    {
    }

    private PostgreSqlInboxStore(
        PostgreSqlInboxOptions options,
        Func<CancellationToken, ValueTask<DbConnection>>? connectionFactory,
        TimeProvider? timeProvider,
        bool allowAbstractDbTypes)
    {
        ValidateIdentifier(options.SchemaName, nameof(options));
        ValidateIdentifier(options.TableName, nameof(options));
        ValidateIdentifier(options.TenantColumnName, nameof(options));
        ValidateIdentifier(options.CompanyColumnName, nameof(options));

        _options = options;
        _connectionFactory = connectionFactory;
        _timeProvider = timeProvider;
        _allowAbstractDbTypes = allowAbstractDbTypes;

        var fullTable = $"\"{options.SchemaName}\".\"{options.TableName}\"";
        var cols = "message_id, consumer_name, status, locked_until, processed_at";
        var vals = "@MessageId, @ConsumerName, 0, @LockedUntil, @ProcessedAt";

        if (options.EnableTenantColumn)
        {
            cols += $", \"{options.TenantColumnName}\"";
            vals += ", COALESCE(@TenantId, NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)";
        }

        if (options.EnableCompanyColumn)
        {
            cols += $", \"{options.CompanyColumnName}\"";
            vals += ", COALESCE(@CompanyId, NULLIF(current_setting('app.current_company_id', true), '')::uuid)";
        }

        _claimSql = $"""
            WITH claimed AS (
                INSERT INTO {fullTable} ({cols})
                VALUES ({vals})
                ON CONFLICT (message_id, consumer_name) DO UPDATE
                SET status = 0,
                    locked_until = EXCLUDED.locked_until,
                    processed_at = EXCLUDED.processed_at
                WHERE {fullTable}.status = 0
                  AND ({fullTable}.locked_until IS NULL OR {fullTable}.locked_until <= @Now)
                RETURNING 0 AS claim_outcome
            )
            SELECT claim_outcome FROM claimed
            UNION ALL
            SELECT CASE WHEN existing.status = 1 THEN 2 ELSE 1 END AS claim_outcome
            FROM {fullTable} AS existing
            WHERE existing.message_id = @MessageId
              AND existing.consumer_name = @ConsumerName
              AND NOT EXISTS (SELECT 1 FROM claimed)
            LIMIT 1;
            """;

        _statusLookupSql = $"""
            SELECT status
            FROM {fullTable}
            WHERE message_id = @MessageId
              AND consumer_name = @ConsumerName
            LIMIT 1;
            """;

        _completeSql = $"""
            UPDATE {fullTable}
            SET status = 1,
                locked_until = NULL
            WHERE message_id = @MessageId
              AND consumer_name = @ConsumerName
              AND status = 0;
            """;

        _releaseSql = $"""
            DELETE FROM {fullTable}
            WHERE message_id = @MessageId
              AND consumer_name = @ConsumerName
              AND status = 0;
            """;

        _existsSql = $"""
            SELECT EXISTS (
                SELECT 1
                FROM {fullTable}
                WHERE message_id = @MessageId
                  AND consumer_name = @ConsumerName
                  AND status = 1
            );
            """;

        _purgeSql = $"""
            WITH expired AS (
                SELECT ctid
                FROM {fullTable}
                WHERE status = 1
                  AND processed_at < @OlderThan
                LIMIT {PurgeBatchSize}
            )
            DELETE FROM {fullTable} AS target
            USING expired
            WHERE target.ctid = expired.ctid;
            """;
    }

    internal static PostgreSqlInboxStore CreateForTesting(
        Func<DbConnection> connectionFactory,
        PostgreSqlInboxOptions? options = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(connectionFactory);
        return new PostgreSqlInboxStore(
            options ?? new PostgreSqlInboxOptions(),
            ct => OpenFactoryConnectionAsync(connectionFactory, ct),
            timeProvider,
            allowAbstractDbTypes: true);
    }

    /// <summary>
    /// Gets the compiled parameterized atomic two-phase <c>TryClaimAsync</c> SQL statement.
    /// </summary>
    public string ClaimSql => _claimSql;

    /// <summary>
    /// Gets the compiled parameterized <c>CompleteAsync</c> SQL statement.
    /// </summary>
    public string CompleteSql => _completeSql;

    /// <summary>
    /// Gets the compiled parameterized <c>ReleaseAsync</c> SQL statement.
    /// </summary>
    public string ReleaseSql => _releaseSql;

    /// <summary>
    /// Gets the compiled parameterized <c>HasBeenProcessedAsync</c> SQL statement.
    /// </summary>
    public string ExistsSql => _existsSql;

    /// <summary>
    /// Gets the compiled parameterized batched <c>CTID</c> <c>PurgeExpiredEntriesAsync</c> SQL statement.
    /// </summary>
    public string PurgeSql => _purgeSql;

    /// <summary>
    /// Generates idempotent PostgreSQL DDL for the consumer inbox table according to the configured <see cref="PostgreSqlInboxOptions"/>.
    /// </summary>
    /// <returns>The parameterized PostgreSQL DDL script.</returns>
    public string BuildTableDdl() =>
        BuildTableDdlCore(
            _options.SchemaName,
            _options.TableName,
            _options.EnableTenantColumn,
            _options.TenantColumnName,
            _options.EnableCompanyColumn,
            _options.CompanyColumnName,
            _options.EnableRowLevelSecurity);

    /// <summary>
    /// Generates idempotent PostgreSQL DDL for the two-phase consumer inbox table with optional <c>ENABLE/FORCE ROW LEVEL SECURITY</c>.
    /// </summary>
    /// <param name="schema">The PostgreSQL schema name.</param>
    /// <param name="table">The inbox table name.</param>
    /// <param name="includeTenantColumn"><see langword="true"/> to include a <c>tenant_id UUID</c> column; otherwise, <see langword="false"/>.</param>
    /// <param name="includeCompanyColumn"><see langword="true"/> to include a <c>company_id UUID</c> column; otherwise, <see langword="false"/>.</param>
    /// <param name="enableRowLevelSecurity"><see langword="true"/> to emit <c>ENABLE/FORCE ROW LEVEL SECURITY</c> and an idempotent isolation policy; otherwise, <see langword="false"/>.</param>
    /// <returns>The PostgreSQL DDL script.</returns>
    /// <exception cref="ArgumentException"><paramref name="schema"/> or <paramref name="table"/> is not a valid SQL identifier.</exception>
    public static string BuildRlsTableDdl(
        string schema = "public",
        string table = "inbox_messages",
        bool includeTenantColumn = true,
        bool includeCompanyColumn = true,
        bool enableRowLevelSecurity = true)
    {
        ValidateIdentifier(schema, nameof(schema));
        ValidateIdentifier(table, nameof(table));

        return BuildTableDdlCore(
            schema,
            table,
            includeTenantColumn,
            "tenant_id",
            includeCompanyColumn,
            "company_id",
            enableRowLevelSecurity);
    }

    /// <inheritdoc />
    public async ValueTask<InboxClaimResult> TryClaimAsync(
        IInboxEntry entry,
        TimeSpan leaseDuration,
        IInboxTransactionContext? transaction = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(entry);
        ArgumentException.ThrowIfNullOrWhiteSpace(entry.MessageId);
        ArgumentException.ThrowIfNullOrWhiteSpace(entry.ConsumerName);

        if (leaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(leaseDuration), leaseDuration, "Lease duration must be strictly greater than TimeSpan.Zero.");
        }

        var (conn, tx, ownsConnection) = await AcquireConnectionAsync(transaction, cancellationToken).ConfigureAwait(false);
        try
        {
            return await ExecuteTryClaimInternalAsync(
                entry,
                leaseDuration,
                conn,
                tx,
                _options.AmbientTenantIdResolver?.Invoke(),
                _options.AmbientCompanyIdResolver?.Invoke(),
                cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            if (ownsConnection)
            {
                await conn.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> CompleteAsync(
        string messageId,
        string consumerName,
        IInboxTransactionContext? transaction = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerName);

        var (conn, tx, ownsConnection) = await AcquireConnectionAsync(transaction, cancellationToken).ConfigureAwait(false);
        try
        {
            await using var cmd = CreateCommand(_completeSql, conn, tx);
            cmd.Parameters.Add(new NpgsqlParameter("MessageId", NpgsqlDbType.Varchar) { Value = messageId });
            cmd.Parameters.Add(new NpgsqlParameter("ConsumerName", NpgsqlDbType.Varchar) { Value = consumerName });
            var affected = await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            return affected > 0;
        }
        finally
        {
            if (ownsConnection)
            {
                await conn.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> ReleaseAsync(
        string messageId,
        string consumerName,
        IInboxTransactionContext? transaction = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerName);

        var (conn, tx, ownsConnection) = await AcquireConnectionAsync(transaction, cancellationToken).ConfigureAwait(false);
        try
        {
            await using var cmd = CreateCommand(_releaseSql, conn, tx);
            cmd.Parameters.Add(new NpgsqlParameter("MessageId", NpgsqlDbType.Varchar) { Value = messageId });
            cmd.Parameters.Add(new NpgsqlParameter("ConsumerName", NpgsqlDbType.Varchar) { Value = consumerName });
            var deleted = await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            return deleted > 0;
        }
        finally
        {
            if (ownsConnection)
            {
                await conn.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> HasBeenProcessedAsync(
        string messageId,
        string consumerName,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerName);

        if (_connectionFactory is null)
        {
            throw new InvalidOperationException("NpgsqlDataSource was not configured.");
        }

        await using var conn = await _connectionFactory(cancellationToken).ConfigureAwait(false);
        await using var cmd = CreateCommand(_existsSql, conn, tx: null);
        cmd.Parameters.Add(new NpgsqlParameter("MessageId", NpgsqlDbType.Varchar) { Value = messageId });
        cmd.Parameters.Add(new NpgsqlParameter("ConsumerName", NpgsqlDbType.Varchar) { Value = consumerName });
        var scalar = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return scalar is true;
    }

    /// <inheritdoc />
    public async ValueTask<int> PurgeExpiredEntriesAsync(
        DateTimeOffset olderThan,
        CancellationToken cancellationToken = default)
    {
        if (_connectionFactory is null)
        {
            throw new InvalidOperationException("NpgsqlDataSource was not configured.");
        }

        await using var conn = await _connectionFactory(cancellationToken).ConfigureAwait(false);
        int totalDeleted = 0;
        int deleted;
        do
        {
            await using var cmd = CreateCommand(_purgeSql, conn, tx: null);
            cmd.Parameters.Add(new NpgsqlParameter("OlderThan", NpgsqlDbType.TimestampTz) { Value = olderThan });
            deleted = await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            totalDeleted += deleted;
        }
        while (deleted == PurgeBatchSize && !cancellationToken.IsCancellationRequested);

        return totalDeleted;
    }

    private async ValueTask<InboxClaimResult> ExecuteTryClaimInternalAsync(
        IInboxEntry entry,
        TimeSpan leaseDuration,
        DbConnection conn,
        DbTransaction? tx,
        Guid? tenantId,
        Guid? companyId,
        CancellationToken ct)
    {
        var now = _timeProvider?.GetUtcNow() ?? entry.ProcessedAt;
        var lockedUntil = now.Add(leaseDuration);

        await using var cmd = CreateCommand(_claimSql, conn, tx);
        cmd.Parameters.Add(new NpgsqlParameter("MessageId", NpgsqlDbType.Varchar) { Value = entry.MessageId });
        cmd.Parameters.Add(new NpgsqlParameter("ConsumerName", NpgsqlDbType.Varchar) { Value = entry.ConsumerName });
        cmd.Parameters.Add(new NpgsqlParameter("ProcessedAt", NpgsqlDbType.TimestampTz) { Value = entry.ProcessedAt });
        cmd.Parameters.Add(new NpgsqlParameter("LockedUntil", NpgsqlDbType.TimestampTz) { Value = lockedUntil });
        cmd.Parameters.Add(new NpgsqlParameter("Now", NpgsqlDbType.TimestampTz) { Value = now });

        if (_options.EnableTenantColumn)
        {
            cmd.Parameters.Add(new NpgsqlParameter("TenantId", NpgsqlDbType.Uuid)
            {
                Value = tenantId.HasValue && tenantId.Value != Guid.Empty ? tenantId.Value : DBNull.Value
            });
        }

        if (_options.EnableCompanyColumn)
        {
            cmd.Parameters.Add(new NpgsqlParameter("CompanyId", NpgsqlDbType.Uuid)
            {
                Value = companyId.HasValue && companyId.Value != Guid.Empty ? companyId.Value : DBNull.Value
            });
        }

        var scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        if (scalar is not null && scalar is not DBNull)
        {
            var outcome = Convert.ToInt32(scalar, CultureInfo.InvariantCulture);
            return outcome switch
            {
                0 => InboxClaimResult.Claimed,
                2 => InboxClaimResult.AlreadyCompleted,
                _ => InboxClaimResult.AlreadyInProgress
            };
        }

        await using var statusCmd = CreateCommand(_statusLookupSql, conn, tx);
        statusCmd.Parameters.Add(new NpgsqlParameter("MessageId", NpgsqlDbType.Varchar) { Value = entry.MessageId });
        statusCmd.Parameters.Add(new NpgsqlParameter("ConsumerName", NpgsqlDbType.Varchar) { Value = entry.ConsumerName });
        var statusScalar = await statusCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        if (statusScalar is not null && statusScalar is not DBNull && Convert.ToInt32(statusScalar, CultureInfo.InvariantCulture) == 1)
        {
            return InboxClaimResult.AlreadyCompleted;
        }

        return InboxClaimResult.AlreadyInProgress;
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
        var conn = factory() ?? throw new InvalidOperationException("The configured connection factory returned null.");
        if (conn.State != ConnectionState.Open)
        {
            await conn.OpenAsync(ct).ConfigureAwait(false);
        }

        return conn;
    }

    private async ValueTask<(DbConnection Connection, DbTransaction? Transaction, bool OwnsConnection)> AcquireConnectionAsync(
        IInboxTransactionContext? transaction,
        CancellationToken ct)
    {
        if (transaction is not null)
        {
            var rawConn = transaction is IRelationalInboxTransactionContext relTx ? relTx.Connection : transaction.Connection;
            var rawTx = transaction is IRelationalInboxTransactionContext relTxObj ? relTxObj.Transaction : transaction.Transaction;

            if (rawConn is not DbConnection dbConn || rawTx is not DbTransaction dbTx ||
                (!_allowAbstractDbTypes && (rawConn is not NpgsqlConnection || rawTx is not NpgsqlTransaction)))
            {
                throw new InvalidOperationException("PostgreSqlInboxStore requires an NpgsqlConnection and NpgsqlTransaction when a transaction context is provided.");
            }

            return (dbConn, dbTx, false);
        }

        if (_connectionFactory is null)
        {
            throw new InvalidOperationException("NpgsqlDataSource was not configured; supply an IRelationalInboxTransactionContext or register NpgsqlDataSource.");
        }

        var opened = await _connectionFactory(ct).ConfigureAwait(false);
        return (opened, null, true);
    }

    private static string BuildTableDdlCore(
        string schema,
        string table,
        bool includeTenantColumn,
        string tenantColumnName,
        bool includeCompanyColumn,
        string companyColumnName,
        bool enableRowLevelSecurity)
    {
        var tenantCol = includeTenantColumn ? $"    \"{tenantColumnName}\" UUID NULL,\n" : string.Empty;
        var companyCol = includeCompanyColumn ? $"    \"{companyColumnName}\" UUID NULL,\n" : string.Empty;

        var ddl = $$"""
            CREATE TABLE IF NOT EXISTS "{{schema}}"."{{table}}" (
                message_id VARCHAR(256) NOT NULL,
                consumer_name VARCHAR(256) NOT NULL,
            {{tenantCol}}{{companyCol}}    status SMALLINT NOT NULL DEFAULT 0,
                locked_until TIMESTAMPTZ NULL,
                processed_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (message_id, consumer_name)
            );
            CREATE INDEX IF NOT EXISTS "ix_{{table}}_processed_at" ON "{{schema}}"."{{table}}" (processed_at) WHERE status = 1;
            """;

        if (!enableRowLevelSecurity)
        {
            return ddl;
        }

        string rlsCondition = (includeTenantColumn, includeCompanyColumn) switch
        {
            (true, true) =>
                "(current_setting('app.current_plane', true) = 'CONTROL') OR (" +
                $"(\"{tenantColumnName}\" IS NULL OR \"{tenantColumnName}\" = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid) AND " +
                $"(\"{companyColumnName}\" IS NULL OR \"{companyColumnName}\" = NULLIF(current_setting('app.current_company_id', true), '')::uuid))",
            (true, false) =>
                "(current_setting('app.current_plane', true) = 'CONTROL') OR " +
                $"(\"{tenantColumnName}\" IS NULL OR \"{tenantColumnName}\" = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)",
            (false, true) =>
                "(current_setting('app.current_plane', true) = 'CONTROL') OR " +
                $"(\"{companyColumnName}\" IS NULL OR \"{companyColumnName}\" = NULLIF(current_setting('app.current_company_id', true), '')::uuid)",
            _ => "true"
        };

        return ddl + "\n" + $$"""
            ALTER TABLE "{{schema}}"."{{table}}" ENABLE ROW LEVEL SECURITY;
            ALTER TABLE "{{schema}}"."{{table}}" FORCE ROW LEVEL SECURITY;
            DO $$
            BEGIN
                IF NOT EXISTS (
                    SELECT 1 FROM pg_policies
                    WHERE schemaname = '{{schema}}'
                      AND tablename = '{{table}}'
                      AND policyname = 'p_{{table}}_rls_isolation'
                ) THEN
                    CREATE POLICY "p_{{table}}_rls_isolation"
                        ON "{{schema}}"."{{table}}"
                        AS PERMISSIVE
                        FOR ALL
                        USING ({{rlsCondition}})
                        WITH CHECK ({{rlsCondition}});
                END IF;
            END
            $$;
            """;
    }

    private static void ValidateIdentifier(string identifier, string paramName)
    {
        if (string.IsNullOrWhiteSpace(identifier) || !SafeIdentifierRegex().IsMatch(identifier))
        {
            throw new ArgumentException($"Invalid SQL identifier '{identifier}'.", paramName);
        }
    }
}
