// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Outbox.Storage.SqlServer;

/// <summary>
/// Provides a SQL Server implementation of <see cref="IDeadLetterRepository"/>.
/// </summary>
public sealed class SqlServerDeadLetterRepository : IDeadLetterRepository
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
    /// Initializes a new instance of the <see cref="SqlServerDeadLetterRepository"/> class.
    /// </summary>
    /// <param name="connectionFactory">The factory that creates SQL Server connections.</param>
    /// <param name="options">The outbox runtime options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connectionFactory"/> or <paramref name="options"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The configured schema or table name in <paramref name="options"/> contains invalid characters.</exception>
    public SqlServerDeadLetterRepository(Func<IDbConnection> connectionFactory, IOptionsMonitor<OutboxRuntimeOptions> options)
        : this(connectionFactory, options, allowAbstractDbTypes: false)
    {
    }

    internal static SqlServerDeadLetterRepository CreateForTesting(Func<IDbConnection> connectionFactory, IOptionsMonitor<OutboxRuntimeOptions> options) =>
        new(connectionFactory, options, allowAbstractDbTypes: true);

    private SqlServerDeadLetterRepository(Func<IDbConnection> connectionFactory, IOptionsMonitor<OutboxRuntimeOptions> options, bool allowAbstractDbTypes)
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

        var schema = string.IsNullOrWhiteSpace(rawSchema) ? "dbo" : rawSchema;
        var table = rawTable + "_dead_letters";
        var fullTableName = $"[{schema}].[{table}]";

        _insertSql = $@"
            IF NOT EXISTS (SELECT 1 FROM {fullTableName} WITH (UPDLOCK, HOLDLOCK) WHERE id = @Id)
            BEGIN
                INSERT INTO {fullTableName} (id, original_message_id, type, payload, correlation_id, causation_id, headers_json, created_at, retry_count, reason, last_error)
                VALUES (@Id, @OriginalMessageId, @Type, @Payload, @CorrelationId, @CausationId, @HeadersJson, @CreatedAt, @RetryCount, @ErrorReason, @LastError)
            END;";

        _getSql = $@"
            SELECT TOP (@Limit) id, original_message_id, type, payload, correlation_id, causation_id, headers_json, created_at, dead_lettered_at, retry_count, reason, last_error
            FROM {fullTableName}
            WHERE (@After IS NULL OR dead_lettered_at > @After)
            ORDER BY dead_lettered_at ASC;";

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
        bool closeConn = false;

        if (transaction != null)
        {
            conn = transaction.Connection as DbConnection;
            if (conn is null || (!_allowAbstractDbTypes && conn is not Microsoft.Data.SqlClient.SqlConnection))
            {
                throw new InvalidOperationException("Connection must be a SqlConnection");
            }

            tx = transaction.Transaction as DbTransaction;
        }
        else
        {
            conn = CreateConnection();
            closeConn = true;
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        }

        try
        {
            await using var cmd = CreateCommand(_insertSql, conn, tx);
            AddParameter(cmd, "@Id", message.Id);
            AddParameter(cmd, "@OriginalMessageId", message.OriginalMessageId);
            AddParameter(cmd, "@Type", message.MessageType);
            AddParameter(cmd, "@Payload", System.Text.Encoding.UTF8.GetString(message.Payload.Span));
            AddParameter(cmd, "@CorrelationId", (object?)message.CorrelationId ?? DBNull.Value);
            AddParameter(cmd, "@CausationId", (object?)message.CausationId ?? DBNull.Value);
            AddParameter(cmd, "@HeadersJson", System.Text.Encoding.UTF8.GetString(message.Headers.Span));
            AddParameter(cmd, "@CreatedAt", message.CreatedAt);
            AddParameter(cmd, "@RetryCount", message.RetryCount);
            AddParameter(cmd, "@ErrorReason", message.Reason ?? "Unknown");
            AddParameter(cmd, "@LastError", (object?)message.LastError ?? DBNull.Value);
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
        await using var conn = CreateConnection();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var cmd = CreateCommand(_getSql, conn, tx: null);
        AddParameter(cmd, "@Limit", limit);
        AddParameter(cmd, "@After", (object?)after ?? DBNull.Value);

        var results = new List<DeadLetterMessage>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            results.Add(new DeadLetterMessage(
                reader.GetGuid(0),
                reader.GetGuid(1),
                reader.GetString(2),
                System.Text.Encoding.UTF8.GetBytes(reader.IsDBNull(3) ? "{}" : reader.GetString(3)),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                System.Text.Encoding.UTF8.GetBytes(reader.IsDBNull(6) ? "{}" : reader.GetString(6)),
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
        AddParameter(cmd, "@OlderThan", olderThan);
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private DbConnection CreateConnection()
    {
        var raw = _connectionFactory();
        if (raw is not DbConnection dbConn || (!_allowAbstractDbTypes && raw is not Microsoft.Data.SqlClient.SqlConnection))
        {
            throw new InvalidOperationException("Connection must be a SqlConnection");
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



