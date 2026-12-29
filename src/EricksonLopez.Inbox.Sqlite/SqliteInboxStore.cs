// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Globalization;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox.Persistence;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Inbox.Sqlite;

/// <summary>
/// Provides a SQLite implementation of <see cref="IInboxStore"/> supporting atomic single-command two-phase lease-fenced
/// consumer idempotency deduplication backed by <see cref="SqliteConnection"/>.
/// </summary>
public sealed partial class SqliteInboxStore : IInboxStore
{
    [GeneratedRegex("^[a-zA-Z0-9_]+$", RegexOptions.None, 1000)]
    private static partial Regex SafeIdentifierRegex();

    private const int PurgeBatchSize = 5000;

    private readonly Func<SqliteConnection>? _connectionFactory;
    private readonly SqliteInboxOptions _options;
    private readonly TimeProvider? _timeProvider;
    private readonly string _fullTable;
    private readonly string _claimSql;
    private readonly string _completeSql;
    private readonly string _releaseSql;
    private readonly string _existsSql;
    private readonly string _purgeSql;

    /// <summary>
    /// Initializes a new instance of the <see cref="SqliteInboxStore"/> class resolved via dependency injection.
    /// </summary>
    /// <param name="options">Optional inbox configuration options.</param>
    /// <param name="timeProvider">Optional time provider for lease expiration checks.</param>
    /// <exception cref="ArgumentException">The configured table name is not a valid SQL identifier.</exception>
    [ActivatorUtilitiesConstructor]
    public SqliteInboxStore(IOptions<SqliteInboxOptions>? options = null, TimeProvider? timeProvider = null)
        : this(options?.Value ?? new SqliteInboxOptions(), connectionFactory: null, timeProvider)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="SqliteInboxStore"/> class with explicit options.
    /// </summary>
    /// <param name="options">The inbox configuration options.</param>
    /// <param name="timeProvider">Optional time provider for lease expiration checks.</param>
    /// <exception cref="ArgumentNullException"><paramref name="options"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The configured table name is not a valid SQL identifier.</exception>
    public SqliteInboxStore(SqliteInboxOptions options, TimeProvider? timeProvider = null)
        : this(options ?? throw new ArgumentNullException(nameof(options)), connectionFactory: null, timeProvider)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="SqliteInboxStore"/> class using a custom <see cref="SqliteConnection"/> factory.
    /// </summary>
    /// <param name="connectionFactory">The factory creating <see cref="SqliteConnection"/> instances.</param>
    /// <param name="options">Optional inbox configuration options.</param>
    /// <param name="timeProvider">Optional time provider for lease expiration checks.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connectionFactory"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The configured table name is not a valid SQL identifier.</exception>
    public SqliteInboxStore(
        Func<SqliteConnection> connectionFactory,
        IOptions<SqliteInboxOptions>? options = null,
        TimeProvider? timeProvider = null)
        : this(options?.Value ?? new SqliteInboxOptions(), connectionFactory ?? throw new ArgumentNullException(nameof(connectionFactory)), timeProvider)
    {
    }

    private SqliteInboxStore(
        SqliteInboxOptions options,
        Func<SqliteConnection>? connectionFactory,
        TimeProvider? timeProvider)
    {
        ValidateIdentifier(options.TableName, nameof(options));

        _options = options;
        _connectionFactory = connectionFactory;
        _timeProvider = timeProvider;

        _fullTable = $"\"{options.TableName}\"";

        _claimSql = $"""
            INSERT INTO {_fullTable} (message_id, consumer_name, status, locked_until, processed_at)
            VALUES (@MessageId, @ConsumerName, 0, @LockedUntil, @ProcessedAt)
            ON CONFLICT (message_id, consumer_name) DO UPDATE
            SET status = 0,
                locked_until = excluded.locked_until,
                processed_at = excluded.processed_at
            WHERE {_fullTable}.status = 0
              AND ({_fullTable}.locked_until IS NULL OR {_fullTable}.locked_until <= @Now);

            SELECT CASE
                WHEN changes() > 0 THEN 0
                WHEN status = 1 THEN 2
                ELSE 1
            END
            FROM {_fullTable}
            WHERE message_id = @MessageId
              AND consumer_name = @ConsumerName;
            """;

        _completeSql = $"""
            UPDATE {_fullTable}
            SET status = 1,
                locked_until = NULL
            WHERE message_id = @MessageId
              AND consumer_name = @ConsumerName
              AND status = 0;
            """;

        _releaseSql = $"""
            DELETE FROM {_fullTable}
            WHERE message_id = @MessageId
              AND consumer_name = @ConsumerName
              AND status = 0;
            """;

        _existsSql = $"""
            SELECT EXISTS (
                SELECT 1
                FROM {_fullTable}
                WHERE message_id = @MessageId
                  AND consumer_name = @ConsumerName
                  AND status = 1
            );
            """;

        _purgeSql = $"""
            DELETE FROM {_fullTable}
            WHERE rowid IN (
                SELECT rowid
                FROM {_fullTable}
                WHERE status = 1
                  AND processed_at < @OlderThan
                LIMIT {PurgeBatchSize}
            );
            """;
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
    /// Gets the compiled parameterized batched <c>PurgeExpiredEntriesAsync</c> SQL statement.
    /// </summary>
    public string PurgeSql => _purgeSql;

    /// <summary>
    /// Generates idempotent SQLite DDL for creating the consumer inbox table and partial purge index.
    /// </summary>
    /// <returns>The SQLite DDL script.</returns>
    public string BuildTableDdl() =>
        $"""
        CREATE TABLE IF NOT EXISTS {_fullTable} (
            message_id TEXT NOT NULL,
            consumer_name TEXT NOT NULL,
            status INTEGER NOT NULL DEFAULT 0,
            locked_until TEXT NULL,
            processed_at TEXT NOT NULL,
            PRIMARY KEY (message_id, consumer_name)
        );
        CREATE INDEX IF NOT EXISTS "ix_{_options.TableName}_processed_at"
            ON {_fullTable} (processed_at)
            WHERE status = 1;
        """;

    /// <summary>
    /// Ensures the SQLite consumer inbox table and indexes exist in the target database.
    /// </summary>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous DDL creation operation.</returns>
    public async ValueTask EnsureTableCreatedAsync(CancellationToken cancellationToken = default)
    {
        var (conn, _, ownsConnection) = await AcquireConnectionAsync(transaction: null, cancellationToken).ConfigureAwait(false);
        try
        {
            await using var cmd = new SqliteCommand(BuildTableDdl(), conn);
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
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
            await using var cmd = new SqliteCommand(_claimSql, conn, tx);
            cmd.Parameters.Add(new SqliteParameter("@MessageId", SqliteType.Text) { Value = entry.MessageId });
            cmd.Parameters.Add(new SqliteParameter("@ConsumerName", SqliteType.Text) { Value = entry.ConsumerName });
            cmd.Parameters.Add(new SqliteParameter("@ProcessedAt", SqliteType.Text) { Value = FormatUtc(entry.ProcessedAt) });
            cmd.Parameters.Add(new SqliteParameter("@LockedUntil", SqliteType.Text) { Value = FormatUtc(lockedUntil) });
            cmd.Parameters.Add(new SqliteParameter("@Now", SqliteType.Text) { Value = FormatUtc(now) });

            var scalar = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            var outcome = Convert.ToInt32(scalar, CultureInfo.InvariantCulture);
            return outcome switch
            {
                0 => InboxClaimResult.Claimed,
                2 => InboxClaimResult.AlreadyCompleted,
                _ => InboxClaimResult.AlreadyInProgress
            };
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
            await using var cmd = new SqliteCommand(_completeSql, conn, tx);
            cmd.Parameters.Add(new SqliteParameter("@MessageId", SqliteType.Text) { Value = messageId });
            cmd.Parameters.Add(new SqliteParameter("@ConsumerName", SqliteType.Text) { Value = consumerName });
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
            await using var cmd = new SqliteCommand(_releaseSql, conn, tx);
            cmd.Parameters.Add(new SqliteParameter("@MessageId", SqliteType.Text) { Value = messageId });
            cmd.Parameters.Add(new SqliteParameter("@ConsumerName", SqliteType.Text) { Value = consumerName });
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
            await using var cmd = new SqliteCommand(_existsSql, conn);
            cmd.Parameters.Add(new SqliteParameter("@MessageId", SqliteType.Text) { Value = messageId });
            cmd.Parameters.Add(new SqliteParameter("@ConsumerName", SqliteType.Text) { Value = consumerName });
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
            var formattedCutoff = FormatUtc(olderThan);
            do
            {
                await using var cmd = new SqliteCommand(_purgeSql, conn);
                cmd.Parameters.Add(new SqliteParameter("@OlderThan", SqliteType.Text) { Value = formattedCutoff });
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

    private static string FormatUtc(DateTimeOffset timestamp) =>
        timestamp.UtcDateTime.ToString("O", CultureInfo.InvariantCulture);

    private async ValueTask<(SqliteConnection Connection, SqliteTransaction? Transaction, bool OwnsConnection)> AcquireConnectionAsync(
        IInboxTransactionContext? transaction,
        CancellationToken ct)
    {
        if (transaction is not null)
        {
            var rawConn = transaction is IRelationalInboxTransactionContext relTx ? relTx.Connection : transaction.Connection;
            var rawTx = transaction is IRelationalInboxTransactionContext relTxObj ? relTxObj.Transaction : transaction.Transaction;

            if (rawConn is not SqliteConnection sqliteConn || rawTx is not SqliteTransaction sqliteTx)
            {
                throw new InvalidOperationException("SqliteInboxStore requires a SqliteConnection and SqliteTransaction when a transaction context is provided.");
            }

            return (sqliteConn, sqliteTx, false);
        }

        SqliteConnection conn;
        if (_connectionFactory is not null)
        {
            conn = _connectionFactory() ?? throw new InvalidOperationException("The configured SqliteConnection factory returned null.");
        }
        else if (!string.IsNullOrWhiteSpace(_options.ConnectionString))
        {
            conn = new SqliteConnection(_options.ConnectionString);
        }
        else
        {
            throw new InvalidOperationException("No SQLite connection string or connection factory was configured on SqliteInboxStore.");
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
