// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data;
using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Outbox.Storage.Sqlite;

/// <summary>
/// Provides an SQLite implementation of <see cref="IDeadLetterRepository"/>.
/// </summary>
public sealed partial class SqliteDeadLetterRepository : IDeadLetterRepository
{
    private readonly Func<IDbConnection> _connectionFactory;
    private readonly string _insertSql;
    private readonly string _getSql;
    private readonly string _deleteSql;
    private readonly string _purgeSql;

    /// <inheritdoc/>
    public bool IsFirstPartyImplementation => true;

    /// <summary>
    /// Initializes a new instance of the <see cref="SqliteDeadLetterRepository"/> class.
    /// </summary>
    /// <param name="connectionFactory">The factory that creates SQLite connections.</param>
    /// <param name="options">The outbox runtime options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connectionFactory"/> or <paramref name="options"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The configured table name contains invalid characters.</exception>
    public SqliteDeadLetterRepository(Func<IDbConnection> connectionFactory, IOptionsMonitor<OutboxRuntimeOptions> options)
    {
        _connectionFactory = connectionFactory ?? throw new ArgumentNullException(nameof(connectionFactory));
        ArgumentNullException.ThrowIfNull(options);

        var rawTable = options.CurrentValue.TableName;

        if (string.IsNullOrEmpty(rawTable) || !SafeIdentifierRegex().IsMatch(rawTable))
        {
            throw new ArgumentException("Table name contains invalid characters.", nameof(options));
        }

        var fullTableName = $"\"{rawTable}_dead_letters\"";

        _insertSql = $@"
            INSERT OR IGNORE INTO {fullTableName} (id, original_message_id, type, payload, correlation_id, causation_id, headers_json, created_at, dead_lettered_at, retry_count, reason, last_error)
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
        SqliteConnection? conn;
        SqliteTransaction? tx = null;
        bool disposeConn = false;

        if (transaction != null)
        {
            conn = transaction.Connection as SqliteConnection
                ?? throw new InvalidOperationException("Transaction connection must be a SqliteConnection.");
            tx = transaction.Transaction as SqliteTransaction
                ?? throw new InvalidOperationException("Active SqliteTransaction is required.");
        }
        else
        {
            conn = (SqliteConnection)_connectionFactory();
            disposeConn = true;
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        }

        try
        {
            await using var cmd = new SqliteCommand(_insertSql, conn, tx);
            cmd.Parameters.AddWithValue("@Id", message.Id.ToString());
            cmd.Parameters.AddWithValue("@OriginalMessageId", message.OriginalMessageId.ToString());
            cmd.Parameters.AddWithValue("@Type", message.MessageType);
            cmd.Parameters.AddWithValue("@Payload", message.Payload.ToArray());
            cmd.Parameters.AddWithValue("@CorrelationId", (object?)message.CorrelationId ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@CausationId", (object?)message.CausationId ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@HeadersJson", message.Headers.ToArray());
            cmd.Parameters.AddWithValue("@CreatedAt", FormatUtcTimestamp(message.CreatedAt));
            cmd.Parameters.AddWithValue("@DeadLetteredAt", FormatUtcTimestamp(message.DeadLetteredAt));
            cmd.Parameters.AddWithValue("@RetryCount", message.RetryCount);
            cmd.Parameters.AddWithValue("@ErrorReason", message.Reason ?? "Unknown");
            cmd.Parameters.AddWithValue("@LastError", (object?)message.LastError ?? DBNull.Value);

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
        await using var conn = (SqliteConnection)_connectionFactory();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var cmd = new SqliteCommand(_getSql, conn);
        cmd.Parameters.AddWithValue("@Limit", limit);
        cmd.Parameters.AddWithValue("@After", after.HasValue ? FormatUtcTimestamp(after.Value) : (object)DBNull.Value);

        var results = new List<DeadLetterMessage>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            results.Add(new DeadLetterMessage(
                Guid.Parse(reader.GetString(0)),
                Guid.Parse(reader.GetString(1)),
                reader.GetString(2),
                ReadBlobOrText(reader, 3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                ReadBlobOrText(reader, 6),
                DateTimeOffset.Parse(reader.GetString(7), CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal),
                DateTimeOffset.Parse(reader.GetString(8), CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal),
                reader.GetInt32(9),
                reader.IsDBNull(10) ? "Unknown" : reader.GetString(10),
                reader.IsDBNull(11) ? null : reader.GetString(11)));
        }

        return results;
    }

    /// <inheritdoc/>
    public async ValueTask DeleteAsync(Guid id, CancellationToken cancellationToken = default)
    {
        await using var conn = (SqliteConnection)_connectionFactory();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var cmd = new SqliteCommand(_deleteSql, conn);
        cmd.Parameters.AddWithValue("@Id", id.ToString());
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask PurgeAsync(DateTimeOffset olderThan, CancellationToken cancellationToken = default)
    {
        await using var conn = (SqliteConnection)_connectionFactory();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var cmd = new SqliteCommand(_purgeSql, conn);
        cmd.Parameters.AddWithValue("@OlderThan", FormatUtcTimestamp(olderThan));
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static string FormatUtcTimestamp(DateTimeOffset value) =>
        value.UtcDateTime.ToString("O", CultureInfo.InvariantCulture);

    private static byte[] ReadBlobOrText(SqliteDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal))
        {
            return "{}"u8.ToArray();
        }

        var raw = reader.GetValue(ordinal);
        return raw is byte[] bytes ? bytes : Encoding.UTF8.GetBytes(raw.ToString() ?? "{}");
    }

    [GeneratedRegex("^[a-zA-Z0-9_]+$", RegexOptions.None, 1000)]
    private static partial Regex SafeIdentifierRegex();
}
