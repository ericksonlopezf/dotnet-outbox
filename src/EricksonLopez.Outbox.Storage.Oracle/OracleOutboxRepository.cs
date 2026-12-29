// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Extensions.Options;
using Oracle.ManagedDataAccess.Client;

namespace EricksonLopez.Outbox.Storage.Oracle;

/// <summary>
/// Provides an Oracle implementation of <see cref="IOutboxRepository"/>.
/// </summary>
public sealed partial class OracleOutboxRepository : IOutboxRepository
{
    private const int MaxInClauseChunkSize = 900;

    private readonly Func<IDbConnection> _connectionFactory;
    private readonly OutboxRuntimeOptions _options;
    private readonly bool _allowAbstractDbTypes;

    private readonly string _insertSql;
    private readonly string _getMessageSql;
    private readonly string _markDispatchedSql;
    private readonly string _markFailedSql;
    private readonly string _renewLeaseSql;
    private readonly string _releaseInFlightSql;
    private readonly string _claimIdsSql;
    private readonly string _updateClaimedSql;
    private readonly string _hydrateSql;
    private readonly string _reclaimSql;
    private readonly string _countSql;
    private readonly string _purgeDispatchedSql;
    private readonly string _fullTableName;
    private readonly byte[] _ownerBytes;

    /// <summary>
    /// Initializes a new instance of the <see cref="OracleOutboxRepository"/> class.
    /// </summary>
    /// <param name="connectionFactory">The factory that creates Oracle connections.</param>
    /// <param name="options">The runtime options containing thresholds and configurations.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connectionFactory"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The configured schema or table name contains invalid characters.</exception>
    public OracleOutboxRepository(Func<IDbConnection> connectionFactory, IOptions<OutboxRuntimeOptions>? options = null)
        : this(connectionFactory, options, allowAbstractDbTypes: false)
    {
    }

    internal static OracleOutboxRepository CreateForTesting(Func<IDbConnection> connectionFactory, IOptions<OutboxRuntimeOptions>? options = null) =>
        new(connectionFactory, options, allowAbstractDbTypes: true);

    private OracleOutboxRepository(Func<IDbConnection> connectionFactory, IOptions<OutboxRuntimeOptions>? options, bool allowAbstractDbTypes)
    {
        _connectionFactory = connectionFactory ?? throw new ArgumentNullException(nameof(connectionFactory));
        _options = options?.Value ?? new OutboxRuntimeOptions();
        _allowAbstractDbTypes = allowAbstractDbTypes;

        var schema = _options.SchemaName;
        var table = _options.TableName;

        if (!string.IsNullOrEmpty(schema) && !SafeIdentifierRegex().IsMatch(schema))
        {
            throw new ArgumentException("Schema name contains invalid characters.", nameof(options));
        }

        if (string.IsNullOrEmpty(table) || !SafeIdentifierRegex().IsMatch(table))
        {
            throw new ArgumentException("Table name contains invalid characters.", nameof(options));
        }

        _fullTableName = string.IsNullOrEmpty(schema) ? $"\"{table}\"" : $"\"{schema}\".\"{table}\"";
        _ownerBytes = string.IsNullOrWhiteSpace(_options.InstanceId)
            ? Guid.NewGuid().ToByteArray()
            : Guid.TryParse(_options.InstanceId, out var instanceGuid)
                ? instanceGuid.ToByteArray()
                : SHA256.HashData(Encoding.UTF8.GetBytes(_options.InstanceId))[..16];

        _insertSql = $@"
        INSERT INTO {_fullTableName}
            (id, type, payload, correlation_id, causation_id, headers_json, state, created_at, updated_at, deliver_at, retry_count, fencing_token)
        SELECT :Id, :MessageType, :Payload, :CorrelationId, :CausationId, :HeadersJson, 0, :CreatedAt, :CreatedAt, :DeliverAt, 0, 0
        FROM DUAL
        WHERE NOT EXISTS (SELECT 1 FROM {_fullTableName} WHERE id = :Id)";

        _getMessageSql = $@"
        SELECT id, type, payload, correlation_id, causation_id, headers_json, created_at,
               processed_at, deliver_at, state, error, retry_count, fencing_token
        FROM {_fullTableName}
        WHERE id = :Id
        FETCH FIRST 1 ROWS ONLY";

        _markDispatchedSql = _options.DeleteOnDispatch
            ? $@"
        DELETE FROM {_fullTableName}
        WHERE id = :Id
          AND state = 1
          AND (owner_id = :OwnerId OR owner_id IS NULL)
          AND (:FencingToken = 0 OR fencing_token = :FencingToken)"
            : $@"
        UPDATE {_fullTableName}
        SET state = 2,
            processed_at = SYSTIMESTAMP,
            updated_at = SYSTIMESTAMP,
            owner_id = NULL
        WHERE id = :Id
          AND state = 1
          AND (owner_id = :OwnerId OR owner_id IS NULL)
          AND (:FencingToken = 0 OR fencing_token = :FencingToken)";

        _markFailedSql = $@"
        UPDATE {_fullTableName}
        SET state = :State,
            error = :Error,
            updated_at = SYSTIMESTAMP,
            owner_id = NULL,
            retry_count = retry_count + 1,
            deliver_at = CASE
                WHEN :State = 3 THEN SYSTIMESTAMP + NUMTODSINTERVAL(LEAST(POWER(2, LEAST(retry_count, 11)) * 10, :MaxBackoffSeconds), 'SECOND')
                ELSE deliver_at
            END
        WHERE id = :Id
          AND state = 1
          AND (owner_id = :OwnerId OR owner_id IS NULL)
          AND (:FencingToken = 0 OR fencing_token = :FencingToken)";

        _renewLeaseSql = $@"
        UPDATE {_fullTableName}
        SET updated_at = SYSTIMESTAMP
        WHERE id = :Id
          AND state = 1
          AND (owner_id = :OwnerId OR owner_id IS NULL)
          AND (:FencingToken = 0 OR fencing_token = :FencingToken)";

        _releaseInFlightSql = $@"
        UPDATE {_fullTableName}
        SET state = 0,
            updated_at = SYSTIMESTAMP,
            owner_id = NULL,
            deliver_at = COALESCE(:DeliverAt, deliver_at)
        WHERE id = :Id
          AND state = 1
          AND (owner_id = :OwnerId OR owner_id IS NULL)
          AND (:FencingToken = 0 OR fencing_token = :FencingToken)";

        _claimIdsSql = $@"
            SELECT id
            FROM {_fullTableName}
            WHERE state IN (0, 3)
              AND (deliver_at IS NULL OR deliver_at <= SYSTIMESTAMP)
              AND created_at >= SYSTIMESTAMP - NUMTODSINTERVAL(:MaxAgeSeconds, 'SECOND')
            ORDER BY created_at ASC, id ASC
            FOR UPDATE SKIP LOCKED";

        _updateClaimedSql = $@"
            UPDATE {_fullTableName}
            SET state = 1, updated_at = SYSTIMESTAMP, owner_id = :OwnerId, fencing_token = fencing_token + 1
            WHERE id IN ({{0}})";

        _hydrateSql = $@"
            SELECT id, type, payload, correlation_id, causation_id, headers_json, created_at,
                   processed_at, deliver_at, state, error, retry_count, fencing_token
            FROM {_fullTableName}
            WHERE id IN ({{0}})
            ORDER BY created_at ASC, id ASC";

        _reclaimSql = $@"
            UPDATE {_fullTableName}
            SET state = CASE WHEN retry_count + 1 >= :MaxRetryCount THEN 4 ELSE 0 END,
                updated_at = SYSTIMESTAMP,
                owner_id = NULL,
                retry_count = retry_count + 1,
                error = CASE WHEN retry_count + 1 >= :MaxRetryCount THEN TO_CLOB('Dead-lettered: Maximum retry limit exceeded during lease reclamation (poison message).') ELSE error END
            WHERE state = 1
              AND updated_at < SYSTIMESTAMP - NUMTODSINTERVAL(:StaleSeconds, 'SECOND')
              AND ROWNUM <= :ReclaimLimit";

        _countSql = $"SELECT COUNT(*) FROM {_fullTableName} WHERE state IN (0, 3)";

        _purgeDispatchedSql = $@"
            DELETE FROM {_fullTableName}
            WHERE id IN (
                SELECT id FROM (
                    SELECT id FROM {_fullTableName}
                    WHERE state = 2
                      AND (processed_at < :Cutoff OR (processed_at IS NULL AND updated_at < :Cutoff))
                    ORDER BY created_at ASC
                ) WHERE ROWNUM <= :BatchSize
            )";
    }

    /// <inheritdoc/>
    public async ValueTask InsertAsync(OutboxMessage record, IOutboxTransactionContext transaction, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(record);
        if (transaction is null)
        {
            throw new InvalidOperationException("Active database transaction is required.");
        }

        var conn = transaction.Connection as DbConnection
            ?? throw new InvalidOperationException("Transaction connection is null.");
        var dbTx = transaction.Transaction as DbTransaction
            ?? throw new InvalidOperationException("Active database transaction is required.");
        if (dbTx.Connection is not null && !ReferenceEquals(dbTx.Connection, conn))
        {
            throw new InvalidOperationException("Transaction does not belong to the provided connection.");
        }

        await using var cmd = conn.CreateCommand();
        cmd.Transaction = dbTx;
        cmd.CommandText = _insertSql;

        ConfigureCommand(cmd);
        cmd.Parameters.Add(new OracleParameter("Id", OracleDbType.Raw) { Value = record.Id.ToByteArray() });
        cmd.Parameters.Add(new OracleParameter("MessageType", OracleDbType.NVarchar2) { Value = record.MessageType });
        cmd.Parameters.Add(new OracleParameter("Payload", OracleDbType.Blob) { Value = record.Payload.ToArray() });
        cmd.Parameters.Add(new OracleParameter("CorrelationId", OracleDbType.NVarchar2) { Value = (object?)record.CorrelationId ?? DBNull.Value });
        cmd.Parameters.Add(new OracleParameter("CausationId", OracleDbType.NVarchar2) { Value = (object?)record.CausationId ?? DBNull.Value });
        cmd.Parameters.Add(new OracleParameter("HeadersJson", OracleDbType.Blob) { Value = record.Headers.ToArray() });
        cmd.Parameters.Add(new OracleParameter("CreatedAt", OracleDbType.TimeStampTZ) { Value = record.CreatedAt });
        cmd.Parameters.Add(new OracleParameter("DeliverAt", OracleDbType.TimeStampTZ) { Value = record.DeliverAt.HasValue ? (object)record.DeliverAt.Value : DBNull.Value });

        try
        {
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OracleException ex) when (ex.Number == 1)
        {
            // Ignore duplicate primary key under concurrent READ COMMITTED inserts
        }
    }

    /// <inheritdoc/>
    public async ValueTask InsertBatchAsync(ReadOnlyMemory<OutboxMessage> records, IOutboxTransactionContext transaction, CancellationToken cancellationToken = default)
    {
        if (records.IsEmpty)
        {
            return;
        }

        var (conn, oraTx) = ValidateTransaction(transaction);

        var span = records.Span;
        var count = span.Length;

        var idArray = new byte[count][];
        var typeArray = new string[count];
        var payloadArray = new byte[count][];
        var corrArray = new string?[count];
        var causArray = new string?[count];
        var headersArray = new byte[count][];
        var createdArray = new DateTimeOffset[count];
        var deliverArray = new object[count];

        for (int i = 0; i < count; i++)
        {
            var r = span[i];
            idArray[i] = r.Id.ToByteArray();
            typeArray[i] = r.MessageType;
            payloadArray[i] = r.Payload.ToArray();
            corrArray[i] = r.CorrelationId;
            causArray[i] = r.CausationId;
            headersArray[i] = r.Headers.ToArray();
            createdArray[i] = r.CreatedAt;
            deliverArray[i] = r.DeliverAt.HasValue ? (object)r.DeliverAt.Value : DBNull.Value;
        }

        await using var cmd = conn.CreateCommand();
        cmd.Transaction = oraTx;
        cmd.CommandText = _insertSql;
        ConfigureCommand(cmd, arrayBindCount: count);

        cmd.Parameters.Add(new OracleParameter("Id", OracleDbType.Raw) { Value = idArray });
        cmd.Parameters.Add(new OracleParameter("MessageType", OracleDbType.NVarchar2) { Value = typeArray });
        cmd.Parameters.Add(new OracleParameter("Payload", OracleDbType.Blob) { Value = payloadArray });
        cmd.Parameters.Add(new OracleParameter("CorrelationId", OracleDbType.NVarchar2) { Value = corrArray });
        cmd.Parameters.Add(new OracleParameter("CausationId", OracleDbType.NVarchar2) { Value = causArray });
        cmd.Parameters.Add(new OracleParameter("HeadersJson", OracleDbType.Blob) { Value = headersArray });
        cmd.Parameters.Add(new OracleParameter("CreatedAt", OracleDbType.TimeStampTZ) { Value = createdArray });
        cmd.Parameters.Add(new OracleParameter("DeliverAt", OracleDbType.TimeStampTZ) { Value = deliverArray });

        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<OutboxMessage>> FetchPendingAsync(int batchSize, CancellationToken cancellationToken = default)
    {
        if (batchSize <= 0)
        {
            return Array.Empty<OutboxMessage>();
        }

        await using var dbConn = (DbConnection)_connectionFactory();
        await dbConn.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var tx = await dbConn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);

        double maxAgeSeconds = Math.Clamp(_options.MaxMessageAge.TotalSeconds, 1.0, 1_000_000_000.0);
        var claimedIds = new List<byte[]>(Math.Min(batchSize, MaxInClauseChunkSize));

        await using (var claimCmd = dbConn.CreateCommand())
        {
            claimCmd.Transaction = tx;
            ConfigureCommand(claimCmd);

            claimCmd.CommandText = _claimIdsSql;
            AddGenericParameter(claimCmd, "MaxAgeSeconds", maxAgeSeconds);

            await using var reader = await claimCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (claimedIds.Count < batchSize && await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                claimedIds.Add((byte[])reader.GetValue(0));
            }
        }

        if (claimedIds.Count == 0)
        {
            await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
            return Array.Empty<OutboxMessage>();
        }

        var result = new List<OutboxMessage>(claimedIds.Count);

        for (int offset = 0; offset < claimedIds.Count; offset += MaxInClauseChunkSize)
        {
            int chunkLength = Math.Min(MaxInClauseChunkSize, claimedIds.Count - offset);
            var inClause = new StringBuilder();

            await using (var updateCmd = dbConn.CreateCommand())
            {
                updateCmd.Transaction = tx;
                ConfigureCommand(updateCmd);

                for (int i = 0; i < chunkLength; i++)
                {
                    var pName = "Id" + i.ToString(CultureInfo.InvariantCulture);
                    inClause.Append(i == 0 ? ":" : ", :").Append(pName);
                    AddGenericParameter(updateCmd, pName, claimedIds[offset + i]);
                }

                updateCmd.CommandText = _updateClaimedSql.Replace("{0}", inClause.ToString(), StringComparison.Ordinal);
                AddGenericParameter(updateCmd, "OwnerId", _ownerBytes);
                await updateCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            await using (var hydrateCmd = dbConn.CreateCommand())
            {
                hydrateCmd.Transaction = tx;
                ConfigureCommand(hydrateCmd);

                for (int i = 0; i < chunkLength; i++)
                {
                    var pName = "Id" + i.ToString(CultureInfo.InvariantCulture);
                    AddGenericParameter(hydrateCmd, pName, claimedIds[offset + i]);
                }

                hydrateCmd.CommandText = _hydrateSql.Replace("{0}", inClause.ToString(), StringComparison.Ordinal);
                await using var reader = await hydrateCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                await AppendMessagesFromReaderAsync(reader, result, cancellationToken).ConfigureAwait(false);
            }
        }

        await tx.CommitAsync(cancellationToken).ConfigureAwait(false);

        if (claimedIds.Count > MaxInClauseChunkSize && result.Count > 1)
        {
            result.Sort(static (a, b) =>
            {
                var cmp = a.CreatedAt.CompareTo(b.CreatedAt);
                return cmp != 0 ? cmp : a.Id.CompareTo(b.Id);
            });
        }

        return result;
    }

    /// <inheritdoc/>
    public async ValueTask<OutboxMessage?> GetMessageAsync(Guid id, CancellationToken cancellationToken = default)
    {
        await using var dbConn = (DbConnection)_connectionFactory();
        await dbConn.OpenAsync(cancellationToken).ConfigureAwait(false);

        await using var cmd = dbConn.CreateCommand();
        ConfigureCommand(cmd);

        cmd.CommandText = _getMessageSql;
        AddGenericParameter(cmd, "Id", id.ToByteArray());

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        var result = new List<OutboxMessage>(1);
        await AppendMessagesFromReaderAsync(reader, result, cancellationToken).ConfigureAwait(false);
        return result.Count > 0 ? result[0] : null;
    }

    /// <inheritdoc/>
    public ValueTask<OutboxMessage?> GetMessageAsync(Guid id, DateTimeOffset? createdAtHint, CancellationToken cancellationToken = default) =>
        GetMessageAsync(id, cancellationToken);

    /// <inheritdoc/>
    public async ValueTask MarkAsDispatchedAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        await using var conn = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _markDispatchedSql;
        ConfigureCommand(cmd, arrayBindCount: messages.Count);

        var idArray = new byte[messages.Count][];
        var ownerArray = new byte[messages.Count][];
        var fenceArray = new long[messages.Count];
        for (int i = 0; i < messages.Count; i++)
        {
            idArray[i] = messages[i].Id.ToByteArray();
            ownerArray[i] = _ownerBytes;
            fenceArray[i] = messages[i].FencingToken;
        }

        cmd.Parameters.Add(new OracleParameter("Id", OracleDbType.Raw) { Value = idArray });
        cmd.Parameters.Add(new OracleParameter("OwnerId", OracleDbType.Raw) { Value = ownerArray });
        cmd.Parameters.Add(new OracleParameter("FencingToken", OracleDbType.Int64) { Value = fenceArray });
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask MarkAsFailedAsync(IReadOnlyList<OutboxMessage> messages, string error, bool isDeadLetter = false, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        await using var conn = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _markFailedSql;
        ConfigureCommand(cmd, arrayBindCount: messages.Count);

        var stateVal = isDeadLetter ? 4 : 3;
        var maxBackoff = Math.Max(1, _options.MaxBackoffSeconds);
        var stateArray = new int[messages.Count];
        var errorArray = new string?[messages.Count];
        var maxBackoffArray = new int[messages.Count];
        var idArray = new byte[messages.Count][];
        var ownerArray = new byte[messages.Count][];
        var fenceArray = new long[messages.Count];

        for (int i = 0; i < messages.Count; i++)
        {
            stateArray[i] = stateVal;
            errorArray[i] = error;
            maxBackoffArray[i] = maxBackoff;
            idArray[i] = messages[i].Id.ToByteArray();
            ownerArray[i] = _ownerBytes;
            fenceArray[i] = messages[i].FencingToken;
        }

        cmd.Parameters.Add(new OracleParameter("State", OracleDbType.Int32) { Value = stateArray });
        cmd.Parameters.Add(new OracleParameter("Error", OracleDbType.NVarchar2) { Value = errorArray });
        cmd.Parameters.Add(new OracleParameter("MaxBackoffSeconds", OracleDbType.Int32) { Value = maxBackoffArray });
        cmd.Parameters.Add(new OracleParameter("Id", OracleDbType.Raw) { Value = idArray });
        cmd.Parameters.Add(new OracleParameter("OwnerId", OracleDbType.Raw) { Value = ownerArray });
        cmd.Parameters.Add(new OracleParameter("FencingToken", OracleDbType.Int64) { Value = fenceArray });

        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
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

        await using var conn = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _renewLeaseSql;
        ConfigureCommand(cmd, arrayBindCount: messages.Count);

        var idArray = new byte[messages.Count][];
        var ownerArray = new byte[messages.Count][];
        var fenceArray = new long[messages.Count];
        for (int i = 0; i < messages.Count; i++)
        {
            idArray[i] = messages[i].Id.ToByteArray();
            ownerArray[i] = _ownerBytes;
            fenceArray[i] = messages[i].FencingToken;
        }

        cmd.Parameters.Add(new OracleParameter("Id", OracleDbType.Raw) { Value = idArray });
        cmd.Parameters.Add(new OracleParameter("OwnerId", OracleDbType.Raw) { Value = ownerArray });
        cmd.Parameters.Add(new OracleParameter("FencingToken", OracleDbType.Int64) { Value = fenceArray });

        return await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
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

        await using var conn = await OpenConnectionAsync(cancellationToken).ConfigureAwait(false);

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _releaseInFlightSql;
        ConfigureCommand(cmd, arrayBindCount: messages.Count);

        object deliverAtVal = deliverAt.HasValue ? deliverAt.Value : DBNull.Value;
        var deliverArray = new object[messages.Count];
        var idArray = new byte[messages.Count][];
        var ownerArray = new byte[messages.Count][];
        var fenceArray = new long[messages.Count];
        for (int i = 0; i < messages.Count; i++)
        {
            deliverArray[i] = deliverAtVal;
            idArray[i] = messages[i].Id.ToByteArray();
            ownerArray[i] = _ownerBytes;
            fenceArray[i] = messages[i].FencingToken;
        }

        cmd.Parameters.Add(new OracleParameter("DeliverAt", OracleDbType.TimeStampTZ) { Value = deliverArray });
        cmd.Parameters.Add(new OracleParameter("Id", OracleDbType.Raw) { Value = idArray });
        cmd.Parameters.Add(new OracleParameter("OwnerId", OracleDbType.Raw) { Value = ownerArray });
        cmd.Parameters.Add(new OracleParameter("FencingToken", OracleDbType.Int64) { Value = fenceArray });

        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<int> ReclaimStaleMessagesAsync(TimeSpan staleTimeout, CancellationToken cancellationToken = default)
    {
        await using var conn = (DbConnection)_connectionFactory();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _reclaimSql;
        ConfigureCommand(cmd);

        AddGenericParameter(cmd, ":StaleSeconds", Math.Max(0, (int)staleTimeout.TotalSeconds));
        AddGenericParameter(cmd, ":MaxRetryCount", _options.MaxRetryCount);
        AddGenericParameter(cmd, ":ReclaimLimit", Math.Max(1, _options.ReclaimBatchLimit));

        return await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<long> GetPendingCountAsync(CancellationToken cancellationToken = default)
    {
        await using var conn = (DbConnection)_connectionFactory();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _countSql;
        var result = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return Convert.ToInt64(result, CultureInfo.InvariantCulture);
    }

    /// <inheritdoc/>
    public async ValueTask<int> PurgeDispatchedMessagesAsync(
        DateTimeOffset cutoff,
        int batchSize = 1000,
        CancellationToken cancellationToken = default)
    {
        if (batchSize <= 0)
        {
            return 0;
        }

        await using var conn = (DbConnection)_connectionFactory();
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = _purgeDispatchedSql;
        ConfigureCommand(cmd);
        cmd.Parameters.Add(new OracleParameter("Cutoff", OracleDbType.TimeStampTZ) { Value = cutoff });
        cmd.Parameters.Add(new OracleParameter("BatchSize", OracleDbType.Int32) { Value = batchSize });

        return await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static void ConfigureCommand(DbCommand cmd, int? arrayBindCount = null)
    {
        if (cmd is OracleCommand oraCmd)
        {
            oraCmd.BindByName = true;
            if (arrayBindCount.HasValue)
            {
                oraCmd.ArrayBindCount = arrayBindCount.Value;
            }
        }
    }

    private async ValueTask<DbConnection> OpenConnectionAsync(CancellationToken cancellationToken)
    {
        var raw = _connectionFactory();
        if (raw is not DbConnection dbConn || (!_allowAbstractDbTypes && raw is not OracleConnection))
        {
            throw new InvalidOperationException("Not an OracleConnection");
        }

        await dbConn.OpenAsync(cancellationToken).ConfigureAwait(false);
        return dbConn;
    }

    private (DbConnection Connection, DbTransaction Transaction) ValidateTransaction(IOutboxTransactionContext transaction)
    {
        if (transaction is null)
        {
            throw new InvalidOperationException("Active database transaction is required.");
        }

        var conn = transaction.Connection as DbConnection;
        if (conn is null || (!_allowAbstractDbTypes && conn is not OracleConnection))
        {
            throw new InvalidOperationException("Not an OracleConnection");
        }

        var oraTx = transaction.Transaction as DbTransaction;
        if (oraTx is null || (!_allowAbstractDbTypes && oraTx is not OracleTransaction))
        {
            throw new InvalidOperationException("Active OracleTransaction is required.");
        }

        if (oraTx.Connection is not null && !ReferenceEquals(oraTx.Connection, conn))
        {
            throw new InvalidOperationException("Transaction does not belong to the provided OracleConnection.");
        }

        return (conn, oraTx);
    }

    private static void AddGenericParameter(DbCommand cmd, string name, object value)
    {
        var p = cmd.CreateParameter();
        p.ParameterName = name;
        p.Value = value;
        cmd.Parameters.Add(p);
    }

    private static DateTimeOffset ReadOracleTimestamp(DbDataReader reader, int ordinal)
    {
        var raw = reader.GetValue(ordinal);
        return raw is DateTimeOffset dto
            ? dto
            : new DateTimeOffset(Convert.ToDateTime(raw, CultureInfo.InvariantCulture), TimeSpan.Zero);
    }

    private static async Task AppendMessagesFromReaderAsync(
        DbDataReader reader,
        List<OutboxMessage> destination,
        CancellationToken cancellationToken)
    {
        var idOrd = reader.GetOrdinal("id");
        var messageTypeOrd = reader.GetOrdinal("type");
        var payloadOrd = reader.GetOrdinal("payload");
        var correlationIdOrd = reader.GetOrdinal("correlation_id");
        var causationIdOrd = reader.GetOrdinal("causation_id");
        var headersOrd = reader.GetOrdinal("headers_json");
        var createdAtOrd = reader.GetOrdinal("created_at");
        var processedAtOrd = reader.GetOrdinal("processed_at");
        var deliverAtOrd = reader.GetOrdinal("deliver_at");
        var stateOrd = reader.GetOrdinal("state");
        var errorOrd = reader.GetOrdinal("error");
        var retryCountOrd = reader.GetOrdinal("retry_count");
        var fencingTokenOrd = TryGetOrdinal(reader, "fencing_token");

        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            var state = (OutboxMessageStatus)reader.GetInt32(stateOrd);
            var processedAt = reader.IsDBNull(processedAtOrd) ? (DateTimeOffset?)null : ReadOracleTimestamp(reader, processedAtOrd);
            var deliverAt = reader.IsDBNull(deliverAtOrd) ? (DateTimeOffset?)null : ReadOracleTimestamp(reader, deliverAtOrd);
            var fencingToken = fencingTokenOrd >= 0 && !reader.IsDBNull(fencingTokenOrd)
                ? Convert.ToInt64(reader.GetValue(fencingTokenOrd), CultureInfo.InvariantCulture)
                : 0L;

            destination.Add(new OutboxMessage(
                Id: new Guid((byte[])reader.GetValue(idOrd)),
                MessageType: reader.GetString(messageTypeOrd),
                Payload: reader.IsDBNull(payloadOrd) ? "{}"u8.ToArray() : (byte[])reader.GetValue(payloadOrd),
                CorrelationId: reader.IsDBNull(correlationIdOrd) ? null : reader.GetString(correlationIdOrd),
                CausationId: reader.IsDBNull(causationIdOrd) ? null : reader.GetString(causationIdOrd),
                Headers: reader.IsDBNull(headersOrd) ? "{}"u8.ToArray() : (byte[])reader.GetValue(headersOrd),
                CreatedAt: ReadOracleTimestamp(reader, createdAtOrd),
                ProcessedAt: processedAt,
                DeliverAt: deliverAt,
                Status: state,
                RetryCount: reader.GetInt32(retryCountOrd),
                Error: reader.IsDBNull(errorOrd) ? null : reader.GetString(errorOrd))
            {
                FencingToken = fencingToken
            });
        }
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

    [GeneratedRegex("^[a-zA-Z0-9_]+$", RegexOptions.None, 1000)]
    private static partial Regex SafeIdentifierRegex();
}
