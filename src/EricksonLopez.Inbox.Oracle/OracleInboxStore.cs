// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Oracle.ManagedDataAccess.Client;

namespace EricksonLopez.Inbox.Oracle;

/// <summary>
/// Provides an Oracle Database implementation of <see cref="IInboxStore"/> supporting atomic two-phase lease-fenced
/// consumer idempotency deduplication backed by <see cref="OracleConnection"/>.
/// </summary>
public sealed partial class OracleInboxStore : IInboxStore
{
    [GeneratedRegex("^[a-zA-Z0-9_]+$", RegexOptions.None, 1000)]
    private static partial Regex SafeIdentifierRegex();

    private const int PurgeBatchSize = 5000;

    private readonly Func<DbConnection>? _connectionFactory;
    private readonly bool _allowAbstractDbTypes;
    private readonly OracleInboxOptions _options;
    private readonly TimeProvider? _timeProvider;
    private readonly string _fullTable;
    private readonly string _tableUpper;
    private readonly string _insertSql;
    private readonly string _stealLeaseSql;
    private readonly string _statusLookupSql;
    private readonly string _completeSql;
    private readonly string _releaseSql;
    private readonly string _existsSql;
    private readonly string _purgeSql;

    /// <summary>
    /// Initializes a new instance of the <see cref="OracleInboxStore"/> class resolved via dependency injection.
    /// </summary>
    /// <param name="options">Optional inbox configuration options.</param>
    /// <param name="timeProvider">Optional time provider for lease expiration checks.</param>
    /// <exception cref="ArgumentException">The configured schema or table name is not a valid SQL identifier.</exception>
    [ActivatorUtilitiesConstructor]
    public OracleInboxStore(IOptions<OracleInboxOptions>? options = null, TimeProvider? timeProvider = null)
        : this(options?.Value ?? new OracleInboxOptions(), connectionFactory: null, timeProvider)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="OracleInboxStore"/> class with explicit options.
    /// </summary>
    /// <param name="options">The inbox configuration options.</param>
    /// <param name="timeProvider">Optional time provider for lease expiration checks.</param>
    /// <exception cref="ArgumentNullException"><paramref name="options"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The configured schema or table name is not a valid SQL identifier.</exception>
    public OracleInboxStore(OracleInboxOptions options, TimeProvider? timeProvider = null)
        : this(options ?? throw new ArgumentNullException(nameof(options)), connectionFactory: null, timeProvider)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="OracleInboxStore"/> class using a custom <see cref="OracleConnection"/> factory.
    /// </summary>
    /// <param name="connectionFactory">The factory creating <see cref="OracleConnection"/> instances.</param>
    /// <param name="options">Optional inbox configuration options.</param>
    /// <param name="timeProvider">Optional time provider for lease expiration checks.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connectionFactory"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The configured schema or table name is not a valid SQL identifier.</exception>
    public OracleInboxStore(
        Func<OracleConnection> connectionFactory,
        IOptions<OracleInboxOptions>? options = null,
        TimeProvider? timeProvider = null)
        : this(options?.Value ?? new OracleInboxOptions(), connectionFactory ?? throw new ArgumentNullException(nameof(connectionFactory)), timeProvider)
    {
    }

    private OracleInboxStore(
        OracleInboxOptions options,
        Func<DbConnection>? connectionFactory,
        TimeProvider? timeProvider,
        bool allowAbstractDbTypes = false)
    {
        if (!string.IsNullOrEmpty(options.SchemaName))
        {
            ValidateIdentifier(options.SchemaName, nameof(options));
        }

        ValidateIdentifier(options.TableName, nameof(options));

        _options = options;
        _connectionFactory = connectionFactory;
        _timeProvider = timeProvider;
        _allowAbstractDbTypes = allowAbstractDbTypes;

        var schemaUpper = string.IsNullOrEmpty(options.SchemaName) ? string.Empty : options.SchemaName.ToUpperInvariant();
        _tableUpper = options.TableName.ToUpperInvariant();
        _fullTable = string.IsNullOrEmpty(schemaUpper)
            ? $"\"{_tableUpper}\""
            : $"\"{schemaUpper}\".\"{_tableUpper}\"";

        _insertSql = $"""
            INSERT INTO {_fullTable} ("MESSAGE_ID", "CONSUMER_NAME", "STATUS", "LOCKED_UNTIL", "PROCESSED_AT")
            SELECT :MessageId, :ConsumerName, 0, :LockedUntil, :ProcessedAt FROM DUAL
            WHERE NOT EXISTS (
                SELECT 1 FROM {_fullTable}
                WHERE "MESSAGE_ID" = :MessageId AND "CONSUMER_NAME" = :ConsumerName
            )
            """;

        _stealLeaseSql = $"""
            UPDATE {_fullTable}
            SET "STATUS" = 0,
                "LOCKED_UNTIL" = :LockedUntil,
                "PROCESSED_AT" = :ProcessedAt
            WHERE "MESSAGE_ID" = :MessageId
              AND "CONSUMER_NAME" = :ConsumerName
              AND "STATUS" = 0
              AND ("LOCKED_UNTIL" IS NULL OR "LOCKED_UNTIL" <= :Now)
            """;

        _statusLookupSql = $"""
            SELECT "STATUS"
            FROM {_fullTable}
            WHERE "MESSAGE_ID" = :MessageId
              AND "CONSUMER_NAME" = :ConsumerName
            FETCH FIRST 1 ROWS ONLY
            """;

        _completeSql = $"""
            UPDATE {_fullTable}
            SET "STATUS" = 1,
                "LOCKED_UNTIL" = NULL
            WHERE "MESSAGE_ID" = :MessageId
              AND "CONSUMER_NAME" = :ConsumerName
              AND "STATUS" = 0
            """;

        _releaseSql = $"""
            DELETE FROM {_fullTable}
            WHERE "MESSAGE_ID" = :MessageId
              AND "CONSUMER_NAME" = :ConsumerName
              AND "STATUS" = 0
            """;

        _existsSql = $"""
            SELECT COUNT(1)
            FROM {_fullTable}
            WHERE "MESSAGE_ID" = :MessageId
              AND "CONSUMER_NAME" = :ConsumerName
              AND "STATUS" = 1
            FETCH FIRST 1 ROWS ONLY
            """;

        _purgeSql = $"""
            DELETE FROM {_fullTable}
            WHERE ROWID IN (
                SELECT ROWID
                FROM {_fullTable}
                WHERE "STATUS" = 1
                  AND "PROCESSED_AT" < :OlderThan
                FETCH FIRST {PurgeBatchSize} ROWS ONLY
            )
            """;
    }

    /// <summary>
    /// Gets the compiled parameterized <c>INSERT</c> SQL statement used for initial claim acquisition.
    /// </summary>
    public string InsertSql => _insertSql;

    /// <summary>
    /// Gets the compiled parameterized expired-lease steal <c>UPDATE</c> SQL statement.
    /// </summary>
    public string StealLeaseSql => _stealLeaseSql;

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
    /// Gets the compiled parameterized batched <c>PurgeExpiredEntriesAsync</c> SQL statement.
    /// </summary>
    public string PurgeSql => _purgeSql;

    internal static OracleInboxStore CreateForTesting(
        Func<DbConnection> connectionFactory,
        OracleInboxOptions? options = null,
        TimeProvider? timeProvider = null) =>
        new(
            options ?? new OracleInboxOptions(),
            connectionFactory ?? throw new ArgumentNullException(nameof(connectionFactory)),
            timeProvider,
            allowAbstractDbTypes: true);

    /// <summary>
    /// Generates Oracle DDL for creating the consumer inbox table and purge index.
    /// </summary>
    /// <returns>The Oracle DDL script.</returns>
    public string BuildTableDdl() =>
        $"""
        CREATE TABLE {_fullTable} (
            "MESSAGE_ID" VARCHAR2(256 CHAR) NOT NULL,
            "CONSUMER_NAME" VARCHAR2(256 CHAR) NOT NULL,
            "STATUS" NUMBER(5) DEFAULT 0 NOT NULL,
            "LOCKED_UNTIL" TIMESTAMP WITH TIME ZONE NULL,
            "PROCESSED_AT" TIMESTAMP WITH TIME ZONE NOT NULL,
            CONSTRAINT "PK_{_tableUpper}" PRIMARY KEY ("MESSAGE_ID", "CONSUMER_NAME")
        );
        CREATE INDEX "IX_{_tableUpper}_PROC_AT" ON {_fullTable} ("STATUS", "PROCESSED_AT");
        """;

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

        var now = _timeProvider?.GetUtcNow() ?? entry.ProcessedAt;
        var lockedUntil = now.Add(leaseDuration);

        var (conn, tx, ownsConnection) = await AcquireConnectionAsync(transaction, cancellationToken).ConfigureAwait(false);
        try
        {
            for (int attempt = 0; attempt < 2; attempt++)
            {
                int inserted;
                await using (var insertCmd = CreateCommand(_insertSql, conn, tx))
                {
                    insertCmd.Parameters.Add(new OracleParameter("MessageId", OracleDbType.Varchar2) { Value = entry.MessageId });
                    insertCmd.Parameters.Add(new OracleParameter("ConsumerName", OracleDbType.Varchar2) { Value = entry.ConsumerName });
                    insertCmd.Parameters.Add(new OracleParameter("LockedUntil", OracleDbType.TimeStampTZ) { Value = lockedUntil });
                    insertCmd.Parameters.Add(new OracleParameter("ProcessedAt", OracleDbType.TimeStampTZ) { Value = entry.ProcessedAt });

                    try
                    {
                        inserted = await insertCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    }
                    catch (OracleException ex) when (ex.Number == 1)
                    {
                        inserted = 0;
                    }
                }

                if (inserted > 0)
                {
                    return InboxClaimResult.Claimed;
                }

                await using (var stealCmd = CreateCommand(_stealLeaseSql, conn, tx))
                {
                    stealCmd.Parameters.Add(new OracleParameter("MessageId", OracleDbType.Varchar2) { Value = entry.MessageId });
                    stealCmd.Parameters.Add(new OracleParameter("ConsumerName", OracleDbType.Varchar2) { Value = entry.ConsumerName });
                    stealCmd.Parameters.Add(new OracleParameter("LockedUntil", OracleDbType.TimeStampTZ) { Value = lockedUntil });
                    stealCmd.Parameters.Add(new OracleParameter("ProcessedAt", OracleDbType.TimeStampTZ) { Value = entry.ProcessedAt });
                    stealCmd.Parameters.Add(new OracleParameter("Now", OracleDbType.TimeStampTZ) { Value = now });

                    var updated = await stealCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    if (updated > 0)
                    {
                        return InboxClaimResult.Claimed;
                    }
                }

                await using var statusCmd = CreateCommand(_statusLookupSql, conn, tx);
                statusCmd.Parameters.Add(new OracleParameter("MessageId", OracleDbType.Varchar2) { Value = entry.MessageId });
                statusCmd.Parameters.Add(new OracleParameter("ConsumerName", OracleDbType.Varchar2) { Value = entry.ConsumerName });

                var statusScalar = await statusCmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                if (statusScalar is not null && statusScalar is not DBNull)
                {
                    return Convert.ToInt32(statusScalar, CultureInfo.InvariantCulture) == 1
                        ? InboxClaimResult.AlreadyCompleted
                        : InboxClaimResult.AlreadyInProgress;
                }
            }

            return InboxClaimResult.AlreadyInProgress;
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
            cmd.Parameters.Add(new OracleParameter("MessageId", OracleDbType.Varchar2) { Value = messageId });
            cmd.Parameters.Add(new OracleParameter("ConsumerName", OracleDbType.Varchar2) { Value = consumerName });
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
            cmd.Parameters.Add(new OracleParameter("MessageId", OracleDbType.Varchar2) { Value = messageId });
            cmd.Parameters.Add(new OracleParameter("ConsumerName", OracleDbType.Varchar2) { Value = consumerName });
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

        var (conn, _, ownsConnection) = await AcquireConnectionAsync(transaction: null, cancellationToken).ConfigureAwait(false);
        try
        {
            await using var cmd = CreateCommand(_existsSql, conn, tx: null);
            cmd.Parameters.Add(new OracleParameter("MessageId", OracleDbType.Varchar2) { Value = messageId });
            cmd.Parameters.Add(new OracleParameter("ConsumerName", OracleDbType.Varchar2) { Value = consumerName });
            var scalar = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            return Convert.ToInt32(scalar, CultureInfo.InvariantCulture) > 0;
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
    public async ValueTask<int> PurgeExpiredEntriesAsync(
        DateTimeOffset olderThan,
        CancellationToken cancellationToken = default)
    {
        var (conn, _, ownsConnection) = await AcquireConnectionAsync(transaction: null, cancellationToken).ConfigureAwait(false);
        try
        {
            int totalDeleted = 0;
            int deleted;
            do
            {
                await using var cmd = CreateCommand(_purgeSql, conn, tx: null);
                cmd.Parameters.Add(new OracleParameter("OlderThan", OracleDbType.TimeStampTZ) { Value = olderThan });
                deleted = await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                totalDeleted += deleted;
            }
            while (deleted == PurgeBatchSize && !cancellationToken.IsCancellationRequested);

            return totalDeleted;
        }
        finally
        {
            if (ownsConnection)
            {
                await conn.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private static DbCommand CreateCommand(string sql, DbConnection conn, DbTransaction? tx)
    {
        var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        if (cmd is OracleCommand oracleCmd)
        {
            oracleCmd.BindByName = true;
        }

        if (tx is not null)
        {
            cmd.Transaction = tx;
        }

        return cmd;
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
                (!_allowAbstractDbTypes && (rawConn is not OracleConnection || rawTx is not OracleTransaction)))
            {
                throw new InvalidOperationException("OracleInboxStore requires an OracleConnection and OracleTransaction when a transaction context is provided.");
            }

            return (dbConn, dbTx, false);
        }

        DbConnection conn;
        if (_connectionFactory is not null)
        {
            conn = _connectionFactory() ?? throw new InvalidOperationException("The configured OracleConnection factory returned null.");
        }
        else if (!string.IsNullOrWhiteSpace(_options.ConnectionString))
        {
            conn = new OracleConnection(_options.ConnectionString);
        }
        else
        {
            throw new InvalidOperationException("No Oracle connection string or connection factory was configured on OracleInboxStore.");
        }

        if (conn.State != ConnectionState.Open)
        {
            await conn.OpenAsync(ct).ConfigureAwait(false);
        }

        return (conn, null, true);
    }

    private static void ValidateIdentifier(string identifier, string paramName)
    {
        if (string.IsNullOrWhiteSpace(identifier) || !SafeIdentifierRegex().IsMatch(identifier))
        {
            throw new ArgumentException($"Invalid SQL identifier '{identifier}'.", paramName);
        }
    }
}
