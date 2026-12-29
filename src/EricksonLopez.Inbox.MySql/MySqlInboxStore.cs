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
using MySqlConnector;

namespace EricksonLopez.Inbox.MySql;

/// <summary>
/// Provides a MySQL implementation of <see cref="IInboxStore"/> supporting atomic two-phase lease-fenced
/// consumer idempotency deduplication backed by <see cref="MySqlConnection"/>.
/// </summary>
public sealed partial class MySqlInboxStore : IInboxStore
{
    [GeneratedRegex("^[a-zA-Z0-9_]+$", RegexOptions.None, 1000)]
    private static partial Regex SafeIdentifierRegex();

    private const int PurgeBatchSize = 5000;

    private readonly Func<DbConnection>? _connectionFactory;
    private readonly bool _allowAbstractDbTypes;
    private readonly MySqlInboxOptions _options;
    private readonly TimeProvider? _timeProvider;
    private readonly string _fullTable;
    private readonly string _insertIgnoreSql;
    private readonly string _stealLeaseSql;
    private readonly string _statusLookupSql;
    private readonly string _completeSql;
    private readonly string _releaseSql;
    private readonly string _existsSql;
    private readonly string _purgeSql;

    /// <summary>
    /// Initializes a new instance of the <see cref="MySqlInboxStore"/> class resolved via dependency injection.
    /// </summary>
    /// <param name="options">Optional inbox configuration options.</param>
    /// <param name="timeProvider">Optional time provider for lease expiration checks.</param>
    /// <exception cref="ArgumentException">The configured schema or table name is not a valid SQL identifier.</exception>
    [ActivatorUtilitiesConstructor]
    public MySqlInboxStore(IOptions<MySqlInboxOptions>? options = null, TimeProvider? timeProvider = null)
        : this(options?.Value ?? new MySqlInboxOptions(), connectionFactory: null, timeProvider)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="MySqlInboxStore"/> class with explicit options.
    /// </summary>
    /// <param name="options">The inbox configuration options.</param>
    /// <param name="timeProvider">Optional time provider for lease expiration checks.</param>
    /// <exception cref="ArgumentNullException"><paramref name="options"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The configured schema or table name is not a valid SQL identifier.</exception>
    public MySqlInboxStore(MySqlInboxOptions options, TimeProvider? timeProvider = null)
        : this(options ?? throw new ArgumentNullException(nameof(options)), connectionFactory: null, timeProvider)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="MySqlInboxStore"/> class using a custom <see cref="MySqlConnection"/> factory.
    /// </summary>
    /// <param name="connectionFactory">The factory creating <see cref="MySqlConnection"/> instances.</param>
    /// <param name="options">Optional inbox configuration options.</param>
    /// <param name="timeProvider">Optional time provider for lease expiration checks.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connectionFactory"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The configured schema or table name is not a valid SQL identifier.</exception>
    public MySqlInboxStore(
        Func<MySqlConnection> connectionFactory,
        IOptions<MySqlInboxOptions>? options = null,
        TimeProvider? timeProvider = null)
        : this(options?.Value ?? new MySqlInboxOptions(), connectionFactory ?? throw new ArgumentNullException(nameof(connectionFactory)), timeProvider)
    {
    }

    private MySqlInboxStore(
        MySqlInboxOptions options,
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

        _fullTable = string.IsNullOrEmpty(options.SchemaName)
            ? $"`{options.TableName}`"
            : $"`{options.SchemaName}`.`{options.TableName}`";

        _insertIgnoreSql = $"""
            INSERT IGNORE INTO {_fullTable} (`message_id`, `consumer_name`, `status`, `locked_until`, `processed_at`)
            VALUES (@MessageId, @ConsumerName, 0, @LockedUntil, @ProcessedAt);
            """;

        _stealLeaseSql = $"""
            UPDATE {_fullTable}
            SET `status` = 0,
                `locked_until` = @LockedUntil,
                `processed_at` = @ProcessedAt
            WHERE `message_id` = @MessageId
              AND `consumer_name` = @ConsumerName
              AND `status` = 0
              AND (`locked_until` IS NULL OR `locked_until` <= @Now);
            """;

        _statusLookupSql = $"""
            SELECT `status`
            FROM {_fullTable}
            WHERE `message_id` = @MessageId
              AND `consumer_name` = @ConsumerName
            LIMIT 1;
            """;

        _completeSql = $"""
            UPDATE {_fullTable}
            SET `status` = 1,
                `locked_until` = NULL
            WHERE `message_id` = @MessageId
              AND `consumer_name` = @ConsumerName
              AND `status` = 0;
            """;

        _releaseSql = $"""
            DELETE FROM {_fullTable}
            WHERE `message_id` = @MessageId
              AND `consumer_name` = @ConsumerName
              AND `status` = 0;
            """;

        _existsSql = $"""
            SELECT EXISTS (
                SELECT 1
                FROM {_fullTable}
                WHERE `message_id` = @MessageId
                  AND `consumer_name` = @ConsumerName
                  AND `status` = 1
            );
            """;

        _purgeSql = $"""
            DELETE FROM {_fullTable}
            WHERE `status` = 1
              AND `processed_at` < @OlderThan
            LIMIT {PurgeBatchSize};
            """;
    }

    /// <summary>
    /// Gets the compiled parameterized <c>INSERT IGNORE</c> SQL statement used for initial claim acquisition.
    /// </summary>
    public string InsertIgnoreSql => _insertIgnoreSql;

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

    /// <summary>
    /// Generates idempotent MySQL DDL for creating the consumer inbox table and purge index.
    /// </summary>
    /// <returns>The MySQL DDL script.</returns>
    internal static MySqlInboxStore CreateForTesting(
        Func<DbConnection> connectionFactory,
        MySqlInboxOptions? options = null,
        TimeProvider? timeProvider = null) =>
        new(
            options ?? new MySqlInboxOptions(),
            connectionFactory ?? throw new ArgumentNullException(nameof(connectionFactory)),
            timeProvider,
            allowAbstractDbTypes: true);

    /// <summary>
    /// Generates idempotent MySQL DDL for creating the consumer inbox table and purge index.
    /// </summary>
    /// <returns>The MySQL DDL script.</returns>
    public string BuildTableDdl() =>
        $"""
        CREATE TABLE IF NOT EXISTS {_fullTable} (
            `message_id` VARCHAR(256) NOT NULL,
            `consumer_name` VARCHAR(256) NOT NULL,
            `status` SMALLINT NOT NULL DEFAULT 0,
            `locked_until` DATETIME(6) NULL,
            `processed_at` DATETIME(6) NOT NULL,
            PRIMARY KEY (`message_id`, `consumer_name`),
            INDEX `ix_{_options.TableName}_status_processed_at` (`status`, `processed_at`)
        ) ENGINE=InnoDB;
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
                await using (var insertCmd = CreateCommand(_insertIgnoreSql, conn, tx))
                {
                    insertCmd.Parameters.Add(new MySqlParameter("@MessageId", MySqlDbType.VarChar) { Value = entry.MessageId });
                    insertCmd.Parameters.Add(new MySqlParameter("@ConsumerName", MySqlDbType.VarChar) { Value = entry.ConsumerName });
                    insertCmd.Parameters.Add(new MySqlParameter("@LockedUntil", MySqlDbType.DateTime) { Value = lockedUntil.UtcDateTime });
                    insertCmd.Parameters.Add(new MySqlParameter("@ProcessedAt", MySqlDbType.DateTime) { Value = entry.ProcessedAt.UtcDateTime });

                    var inserted = await insertCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    if (inserted > 0)
                    {
                        return InboxClaimResult.Claimed;
                    }
                }

                await using (var stealCmd = CreateCommand(_stealLeaseSql, conn, tx))
                {
                    stealCmd.Parameters.Add(new MySqlParameter("@MessageId", MySqlDbType.VarChar) { Value = entry.MessageId });
                    stealCmd.Parameters.Add(new MySqlParameter("@ConsumerName", MySqlDbType.VarChar) { Value = entry.ConsumerName });
                    stealCmd.Parameters.Add(new MySqlParameter("@LockedUntil", MySqlDbType.DateTime) { Value = lockedUntil.UtcDateTime });
                    stealCmd.Parameters.Add(new MySqlParameter("@ProcessedAt", MySqlDbType.DateTime) { Value = entry.ProcessedAt.UtcDateTime });
                    stealCmd.Parameters.Add(new MySqlParameter("@Now", MySqlDbType.DateTime) { Value = now.UtcDateTime });

                    var updated = await stealCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    if (updated > 0)
                    {
                        return InboxClaimResult.Claimed;
                    }
                }

                await using var statusCmd = CreateCommand(_statusLookupSql, conn, tx);
                statusCmd.Parameters.Add(new MySqlParameter("@MessageId", MySqlDbType.VarChar) { Value = entry.MessageId });
                statusCmd.Parameters.Add(new MySqlParameter("@ConsumerName", MySqlDbType.VarChar) { Value = entry.ConsumerName });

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
            cmd.Parameters.Add(new MySqlParameter("@MessageId", MySqlDbType.VarChar) { Value = messageId });
            cmd.Parameters.Add(new MySqlParameter("@ConsumerName", MySqlDbType.VarChar) { Value = consumerName });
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
            cmd.Parameters.Add(new MySqlParameter("@MessageId", MySqlDbType.VarChar) { Value = messageId });
            cmd.Parameters.Add(new MySqlParameter("@ConsumerName", MySqlDbType.VarChar) { Value = consumerName });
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
            cmd.Parameters.Add(new MySqlParameter("@MessageId", MySqlDbType.VarChar) { Value = messageId });
            cmd.Parameters.Add(new MySqlParameter("@ConsumerName", MySqlDbType.VarChar) { Value = consumerName });
            var scalar = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            return Convert.ToInt32(scalar, CultureInfo.InvariantCulture) == 1;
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
                cmd.Parameters.Add(new MySqlParameter("@OlderThan", MySqlDbType.DateTime) { Value = olderThan.UtcDateTime });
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
                (!_allowAbstractDbTypes && (rawConn is not MySqlConnection || rawTx is not MySqlTransaction)))
            {
                throw new InvalidOperationException("MySqlInboxStore requires a MySqlConnection and MySqlTransaction when a transaction context is provided.");
            }

            return (dbConn, dbTx, false);
        }

        DbConnection conn;
        if (_connectionFactory is not null)
        {
            conn = _connectionFactory() ?? throw new InvalidOperationException("The configured MySqlConnection factory returned null.");
        }
        else if (!string.IsNullOrWhiteSpace(_options.ConnectionString))
        {
            conn = new MySqlConnection(_options.ConnectionString);
        }
        else
        {
            throw new InvalidOperationException("No MySQL connection string or connection factory was configured on MySqlInboxStore.");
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
