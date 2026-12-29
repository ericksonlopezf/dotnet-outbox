// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox.Persistence;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Inbox.SqlServer;

/// <summary>
/// Provides a SQL Server implementation of <see cref="IInboxStore"/> supporting atomic single-roundtrip two-phase lease-fenced
/// consumer idempotency deduplication with <c>UPDLOCK, HOLDLOCK</c> concurrency isolation.
/// </summary>
public sealed partial class SqlServerInboxStore : IInboxStore
{
    [GeneratedRegex("^[a-zA-Z0-9_]+$", RegexOptions.None, 1000)]
    private static partial Regex SafeIdentifierRegex();

    private const int PurgeBatchSize = 5000;

    private readonly Func<DbConnection>? _connectionFactory;
    private readonly bool _allowAbstractDbTypes;
    private readonly SqlServerInboxOptions _options;
    private readonly TimeProvider? _timeProvider;
    private readonly string _claimSql;
    private readonly string _completeSql;
    private readonly string _releaseSql;
    private readonly string _existsSql;
    private readonly string _purgeSql;

    /// <summary>
    /// Initializes a new instance of the <see cref="SqlServerInboxStore"/> class resolved via dependency injection.
    /// </summary>
    /// <param name="options">Optional inbox configuration options.</param>
    /// <param name="timeProvider">Optional time provider for lease expiration checks.</param>
    /// <exception cref="ArgumentException">The configured schema or table name is not a valid SQL identifier.</exception>
    [ActivatorUtilitiesConstructor]
    public SqlServerInboxStore(IOptions<SqlServerInboxOptions>? options = null, TimeProvider? timeProvider = null)
        : this(options?.Value ?? new SqlServerInboxOptions(), connectionFactory: null, timeProvider)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="SqlServerInboxStore"/> class with explicit options.
    /// </summary>
    /// <param name="options">The inbox configuration options.</param>
    /// <param name="timeProvider">Optional time provider for lease expiration checks.</param>
    /// <exception cref="ArgumentNullException"><paramref name="options"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The configured schema or table name is not a valid SQL identifier.</exception>
    public SqlServerInboxStore(SqlServerInboxOptions options, TimeProvider? timeProvider = null)
        : this(options ?? throw new ArgumentNullException(nameof(options)), connectionFactory: null, timeProvider)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="SqlServerInboxStore"/> class using a custom <see cref="SqlConnection"/> factory.
    /// </summary>
    /// <param name="connectionFactory">The factory creating <see cref="SqlConnection"/> instances.</param>
    /// <param name="options">Optional inbox configuration options.</param>
    /// <param name="timeProvider">Optional time provider for lease expiration checks.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connectionFactory"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The configured schema or table name is not a valid SQL identifier.</exception>
    public SqlServerInboxStore(
        Func<SqlConnection> connectionFactory,
        IOptions<SqlServerInboxOptions>? options = null,
        TimeProvider? timeProvider = null)
        : this(options?.Value ?? new SqlServerInboxOptions(), connectionFactory ?? throw new ArgumentNullException(nameof(connectionFactory)), timeProvider)
    {
    }

    private SqlServerInboxStore(
        SqlServerInboxOptions options,
        Func<DbConnection>? connectionFactory,
        TimeProvider? timeProvider,
        bool allowAbstractDbTypes = false)
    {
        ValidateIdentifier(options.SchemaName, nameof(options));
        ValidateIdentifier(options.TableName, nameof(options));

        _options = options;
        _connectionFactory = connectionFactory;
        _timeProvider = timeProvider;
        _allowAbstractDbTypes = allowAbstractDbTypes;

        var fullTable = $"[{options.SchemaName}].[{options.TableName}]";

        _claimSql = $"""
            DECLARE @Outcome INT;
            UPDATE {fullTable} WITH (UPDLOCK, HOLDLOCK)
            SET [status] = 0,
                [locked_until] = @LockedUntil,
                [processed_at] = @ProcessedAt
            WHERE [message_id] = @MessageId
              AND [consumer_name] = @ConsumerName
              AND [status] = 0
              AND ([locked_until] IS NULL OR [locked_until] <= @Now);

            IF @@ROWCOUNT > 0
            BEGIN
                SET @Outcome = 0;
            END
            ELSE
            BEGIN
                SELECT @Outcome = CASE WHEN [status] = 1 THEN 2 ELSE 1 END
                FROM {fullTable} WITH (UPDLOCK, HOLDLOCK)
                WHERE [message_id] = @MessageId
                  AND [consumer_name] = @ConsumerName;

                IF @Outcome IS NULL
                BEGIN
                    INSERT INTO {fullTable} ([message_id], [consumer_name], [status], [locked_until], [processed_at])
                    VALUES (@MessageId, @ConsumerName, 0, @LockedUntil, @ProcessedAt);
                    SET @Outcome = 0;
                END
            END
            SELECT @Outcome;
            """;

        _completeSql = $"""
            UPDATE {fullTable}
            SET [status] = 1,
                [locked_until] = NULL
            WHERE [message_id] = @MessageId
              AND [consumer_name] = @ConsumerName
              AND [status] = 0;
            """;

        _releaseSql = $"""
            DELETE FROM {fullTable}
            WHERE [message_id] = @MessageId
              AND [consumer_name] = @ConsumerName
              AND [status] = 0;
            """;

        _existsSql = $"""
            SELECT CASE WHEN EXISTS (
                SELECT 1
                FROM {fullTable}
                WHERE [message_id] = @MessageId
                  AND [consumer_name] = @ConsumerName
                  AND [status] = 1
            ) THEN 1 ELSE 0 END;
            """;

        _purgeSql = $"""
            DELETE TOP ({PurgeBatchSize})
            FROM {fullTable}
            WHERE [status] = 1
              AND [processed_at] < @OlderThan;
            """;
    }

    internal static SqlServerInboxStore CreateForTesting(
        Func<DbConnection> connectionFactory,
        SqlServerInboxOptions? options = null,
        TimeProvider? timeProvider = null) =>
        new(
            options ?? new SqlServerInboxOptions(),
            connectionFactory ?? throw new ArgumentNullException(nameof(connectionFactory)),
            timeProvider,
            allowAbstractDbTypes: true);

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
    /// Generates idempotent T-SQL DDL for creating the consumer inbox table and filtered purge index.
    /// </summary>
    /// <returns>The T-SQL DDL script.</returns>
    public string BuildTableDdl() =>
        $"""
        IF OBJECT_ID(N'[{_options.SchemaName}].[{_options.TableName}]', N'U') IS NULL
        BEGIN
            CREATE TABLE [{_options.SchemaName}].[{_options.TableName}] (
                [message_id] NVARCHAR(256) NOT NULL,
                [consumer_name] NVARCHAR(256) NOT NULL,
                [status] SMALLINT NOT NULL CONSTRAINT [DF_{_options.TableName}_status] DEFAULT (0),
                [locked_until] DATETIMEOFFSET NULL,
                [processed_at] DATETIMEOFFSET NOT NULL,
                CONSTRAINT [PK_{_options.TableName}] PRIMARY KEY CLUSTERED ([message_id], [consumer_name])
            );
            CREATE NONCLUSTERED INDEX [IX_{_options.TableName}_processed_at]
                ON [{_options.SchemaName}].[{_options.TableName}] ([processed_at])
                WHERE [status] = 1;
        END;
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
            await using var cmd = CreateCommand(_claimSql, conn, tx);
            cmd.Parameters.Add(new SqlParameter("@MessageId", SqlDbType.NVarChar, 256) { Value = entry.MessageId });
            cmd.Parameters.Add(new SqlParameter("@ConsumerName", SqlDbType.NVarChar, 256) { Value = entry.ConsumerName });
            cmd.Parameters.Add(new SqlParameter("@ProcessedAt", SqlDbType.DateTimeOffset) { Value = entry.ProcessedAt });
            cmd.Parameters.Add(new SqlParameter("@LockedUntil", SqlDbType.DateTimeOffset) { Value = lockedUntil });
            cmd.Parameters.Add(new SqlParameter("@Now", SqlDbType.DateTimeOffset) { Value = now });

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
            await using var cmd = CreateCommand(_completeSql, conn, tx);
            cmd.Parameters.Add(new SqlParameter("@MessageId", SqlDbType.NVarChar, 256) { Value = messageId });
            cmd.Parameters.Add(new SqlParameter("@ConsumerName", SqlDbType.NVarChar, 256) { Value = consumerName });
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
            cmd.Parameters.Add(new SqlParameter("@MessageId", SqlDbType.NVarChar, 256) { Value = messageId });
            cmd.Parameters.Add(new SqlParameter("@ConsumerName", SqlDbType.NVarChar, 256) { Value = consumerName });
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
            cmd.Parameters.Add(new SqlParameter("@MessageId", SqlDbType.NVarChar, 256) { Value = messageId });
            cmd.Parameters.Add(new SqlParameter("@ConsumerName", SqlDbType.NVarChar, 256) { Value = consumerName });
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
                cmd.Parameters.Add(new SqlParameter("@OlderThan", SqlDbType.DateTimeOffset) { Value = olderThan });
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
                (!_allowAbstractDbTypes && (rawConn is not SqlConnection || rawTx is not SqlTransaction)))
            {
                throw new InvalidOperationException("SqlServerInboxStore requires a SqlConnection and SqlTransaction when a transaction context is provided.");
            }

            return (dbConn, dbTx, false);
        }

        DbConnection conn;
        if (_connectionFactory is not null)
        {
            conn = _connectionFactory() ?? throw new InvalidOperationException("The configured SqlConnection factory returned null.");
        }
        else if (!string.IsNullOrWhiteSpace(_options.ConnectionString))
        {
            conn = new SqlConnection(_options.ConnectionString);
        }
        else
        {
            throw new InvalidOperationException("No SQL Server connection string or connection factory was configured on SqlServerInboxStore.");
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
