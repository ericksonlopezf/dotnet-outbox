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
using MySqlConnector;

namespace EricksonLopez.Outbox.Storage.MySql;

/// <summary>
/// Provides a MySQL implementation of <see cref="IDeadLetterRepository"/>.
/// </summary>
public sealed class MySqlDeadLetterRepository : IDeadLetterRepository
{
    private readonly Func<IDbConnection> _connectionFactory;
    private readonly bool _allowAbstractDbTypes;
    private readonly string _insertSql;
    private readonly string _getSql;
    private readonly string _deleteSql;
    private readonly string _purgeSql;

    /// <inheritdoc/>
    public bool IsFirstPartyImplementation => true;

    /// <summary>
    /// Initializes a new instance of the <see cref="MySqlDeadLetterRepository"/> class.
    /// </summary>
    /// <param name="connectionFactory">The factory that creates MySQL connections.</param>
    /// <param name="options">The outbox runtime options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connectionFactory"/> or <paramref name="options"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The configured schema or table name in <paramref name="options"/> contains invalid characters.</exception>
    public MySqlDeadLetterRepository(Func<IDbConnection> connectionFactory, IOptionsMonitor<OutboxRuntimeOptions> options)
        : this(connectionFactory, options, allowAbstractDbTypes: false)
    {
    }

    internal static MySqlDeadLetterRepository CreateForTesting(Func<IDbConnection> connectionFactory, IOptionsMonitor<OutboxRuntimeOptions> options) =>
        new(connectionFactory, options, allowAbstractDbTypes: true);

    private MySqlDeadLetterRepository(Func<IDbConnection> connectionFactory, IOptionsMonitor<OutboxRuntimeOptions> options, bool allowAbstractDbTypes)
    {
        _connectionFactory = connectionFactory ?? throw new ArgumentNullException(nameof(connectionFactory));
        ArgumentNullException.ThrowIfNull(options);
        _allowAbstractDbTypes = allowAbstractDbTypes;

        var rawSchema = options.CurrentValue.SchemaName;
        var rawTable = options.CurrentValue.TableName;

        // Stryker disable all
        if (!string.IsNullOrWhiteSpace(rawSchema) && !System.Text.RegularExpressions.Regex.IsMatch(rawSchema, "^[a-zA-Z0-9_]+$", System.Text.RegularExpressions.RegexOptions.None, TimeSpan.FromSeconds(1)))
            throw new ArgumentException("Schema name contains invalid characters.", nameof(options));
        if (string.IsNullOrEmpty(rawTable) || !System.Text.RegularExpressions.Regex.IsMatch(rawTable, "^[a-zA-Z0-9_]+$", System.Text.RegularExpressions.RegexOptions.None, TimeSpan.FromSeconds(1)))
            throw new ArgumentException("Table name contains invalid characters.", nameof(options));
        // Stryker restore all

        var table = rawTable + "_dead_letters";
        var fullTableName = string.IsNullOrWhiteSpace(rawSchema)
            ? $"`{table}`"
            : $"`{rawSchema}`.`{table}`";

        _insertSql = $@"
            INSERT IGNORE INTO {fullTableName} (id, original_message_id, type, payload, correlation_id, causation_id, headers_json, created_at, dead_lettered_at, retry_count, reason, last_error)
            VALUES (@Id, @OriginalMessageId, @Type, @Payload, @CorrelationId, @CausationId, @HeadersJson, @CreatedAt, @DeadLetteredAt, @RetryCount, @ErrorReason, @LastError);";

        _getSql = $@"
            SELECT id, original_message_id, type, payload, correlation_id, causation_id, headers_json, created_at, dead_lettered_at, retry_count, reason, last_error
            FROM {fullTableName}
            WHERE (@After IS NULL OR dead_lettered_at > @After)
            ORDER BY dead_lettered_at ASC
            LIMIT @Limit;";

        _deleteSql = $"DELETE FROM {fullTableName} WHERE id = @Id;";
        _purgeSql = $"DELETE FROM {fullTableName} WHERE dead_lettered_at < @OlderThan;";
    }

    /// <inheritdoc/>
    public async ValueTask InsertAsync(
        DeadLetterMessage message,
        IOutboxTransactionContext? transaction = default,
        CancellationToken cancellationToken = default)
    {
        DbConnection? conn = null;
        DbTransaction? tx = null;
        bool disposeConn = false;

        if (transaction != null)
        {
            conn = transaction.Connection as DbConnection;
            if (conn is not null && !_allowAbstractDbTypes && conn is not MySqlConnection)
            {
                conn = null;
            }

            tx = transaction.Transaction as DbTransaction;
        }
        else
        {
            conn = CreateConnection();
            disposeConn = true;
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        }

        try
        {
            await using var cmd = CreateCommand(_insertSql, conn!, tx);
            AddParameter(cmd, "@Id", message.Id);
            AddParameter(cmd, "@OriginalMessageId", message.OriginalMessageId);
            AddParameter(cmd, "@Type", message.MessageType);
            AddParameter(cmd, "@Payload", System.Text.Encoding.UTF8.GetString(message.Payload.Span));
            AddParameter(cmd, "@CorrelationId", (object?)message.CorrelationId ?? DBNull.Value);
            AddParameter(cmd, "@CausationId", (object?)message.CausationId ?? DBNull.Value);
            AddParameter(cmd, "@HeadersJson", System.Text.Encoding.UTF8.GetString(message.Headers.Span));
            AddParameter(cmd, "@CreatedAt", message.CreatedAt.UtcDateTime);
            AddParameter(cmd, "@DeadLetteredAt", message.DeadLetteredAt.UtcDateTime);
            AddParameter(cmd, "@RetryCount", message.RetryCount);
            AddParameter(cmd, "@ErrorReason", message.Reason ?? "Unknown");
            AddParameter(cmd, "@LastError", (object?)message.LastError ?? DBNull.Value);

            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            if (disposeConn && conn != null)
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
        await using var conn = CreateConnection();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var cmd = CreateCommand(_getSql, conn, tx: null);
        AddParameter(cmd, "@Limit", limit);
        AddParameter(cmd, "@After", after.HasValue ? (object)after.Value.UtcDateTime : DBNull.Value);

        var results = new List<DeadLetterMessage>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            results.Add(new DeadLetterMessage(
                reader.GetGuid(0),
                reader.GetGuid(1),
                reader.GetString(2),
                reader.IsDBNull(3) ? "{}"u8.ToArray() : reader.GetFieldValue<byte[]>(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                reader.IsDBNull(6) ? "{}"u8.ToArray() : reader.GetFieldValue<byte[]>(6),
                reader.GetFieldValue<DateTimeOffset>(7),
                reader.GetFieldValue<DateTimeOffset>(8),
                reader.GetInt32(9),
                reader.IsDBNull(10) ? "Unknown" : reader.GetString(10),
                reader.IsDBNull(11) ? null : reader.GetString(11)
            ));
        }

        return results;
    }

    /// <inheritdoc/>
    public async ValueTask DeleteAsync(Guid id, CancellationToken cancellationToken = default)
    {
        await using var conn = CreateConnection();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var cmd = CreateCommand(_deleteSql, conn, tx: null);
        AddParameter(cmd, "@Id", id);
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask PurgeAsync(DateTimeOffset olderThan, CancellationToken cancellationToken = default)
    {
        await using var conn = CreateConnection();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var cmd = CreateCommand(_purgeSql, conn, tx: null);
        AddParameter(cmd, "@OlderThan", olderThan.UtcDateTime);
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private DbConnection CreateConnection()
    {
        var raw = _connectionFactory();
        if (raw is not DbConnection dbConn || (!_allowAbstractDbTypes && raw is not MySqlConnection))
        {
            throw new InvalidOperationException("Connection must be a MySqlConnection.");
        }

        return dbConn;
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

    private static void AddParameter(DbCommand cmd, string name, object value)
    {
        var p = cmd.CreateParameter();
        p.ParameterName = name;
        p.Value = value;
        cmd.Parameters.Add(p);
    }
}




