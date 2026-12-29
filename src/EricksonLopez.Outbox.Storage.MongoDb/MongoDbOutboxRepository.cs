// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;

namespace EricksonLopez.Outbox.Storage.MongoDb;

/// <summary>
/// Provides a MongoDB implementation of <see cref="IOutboxRepository"/> using native BSON documents.
/// </summary>
public sealed class MongoDbOutboxRepository : IOutboxRepository
{
    private static readonly int[] PendingAndFailedStates = [0, 3];
    private static readonly byte[] EmptyBytes = [];

    private readonly IMongoCollection<BsonDocument> _collection;
    private readonly OutboxRuntimeOptions _options;
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Initializes a new instance of the <see cref="MongoDbOutboxRepository"/> class.
    /// </summary>
    /// <param name="database">The MongoDB database instance.</param>
    /// <param name="options">Optional outbox runtime options.</param>
    /// <param name="timeProvider">Optional time provider for deterministic clock control.</param>
    /// <exception cref="ArgumentNullException"><paramref name="database"/> is <see langword="null"/>.</exception>
    public MongoDbOutboxRepository(
        IMongoDatabase database,
        IOptions<OutboxRuntimeOptions>? options = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(database);
        _options = options?.Value ?? new OutboxRuntimeOptions();
        _timeProvider = timeProvider ?? TimeProvider.System;
        var collectionName = string.IsNullOrEmpty(_options.TableName) || _options.TableName == "outbox_messages"
            ? "outbox_messages"
            : _options.TableName;
        _collection = database.GetCollection<BsonDocument>(collectionName);
    }

    /// <inheritdoc/>
    public async ValueTask InsertAsync(
        OutboxMessage record,
        IOutboxTransactionContext transaction,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(record);
        var mongoTx = ValidateActiveTransaction(transaction);

        var doc = ToBsonDocument(record);
        try
        {
            await _collection.InsertOneAsync(mongoTx.Session, doc, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (MongoWriteException ex) when (ex.WriteError?.Category == ServerErrorCategory.DuplicateKey)
        {
            // Idempotent duplicate insert guard (ON CONFLICT DO NOTHING equivalent).
        }
    }

    /// <inheritdoc/>
    public async ValueTask InsertBatchAsync(
        ReadOnlyMemory<OutboxMessage> records,
        IOutboxTransactionContext transaction,
        CancellationToken cancellationToken = default)
    {
        var mongoTx = ValidateActiveTransaction(transaction);
        if (records.IsEmpty)
        {
            return;
        }

        var docs = new List<BsonDocument>(records.Length);
        for (int i = 0; i < records.Length; i++)
        {
            docs.Add(ToBsonDocument(records.Span[i]));
        }

        await _collection.InsertManyAsync(mongoTx.Session, docs, new InsertManyOptions { IsOrdered = false }, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<OutboxMessage>> FetchPendingAsync(
        int batchSize,
        CancellationToken cancellationToken = default)
    {
        if (batchSize <= 0)
        {
            return Array.Empty<OutboxMessage>();
        }

        var now = _timeProvider.GetUtcNow().UtcDateTime;
        var minCreatedAt = now - _options.MaxMessageAge;
        var filter = Builders<BsonDocument>.Filter.And(
            Builders<BsonDocument>.Filter.In("state", PendingAndFailedStates),
            Builders<BsonDocument>.Filter.Gte("created_at", minCreatedAt),
            Builders<BsonDocument>.Filter.Or(
                Builders<BsonDocument>.Filter.Eq("deliver_at", BsonNull.Value),
                Builders<BsonDocument>.Filter.Exists("deliver_at", false),
                Builders<BsonDocument>.Filter.Lte("deliver_at", now)
            )
        );

        var sort = Builders<BsonDocument>.Sort.Ascending("created_at").Ascending("_id");

        var update = Builders<BsonDocument>.Update
            .Set("state", 1)
            .Set("owner_id", _options.InstanceId)
            .Set("updated_at", now)
            .Inc("fencing_token", 1L);

        var list = new List<OutboxMessage>(batchSize);

        for (int i = 0; i < batchSize; i++)
        {
            var doc = await _collection.FindOneAndUpdateAsync(
                filter,
                update,
                new FindOneAndUpdateOptions<BsonDocument> { Sort = sort, ReturnDocument = ReturnDocument.After },
                cancellationToken).ConfigureAwait(false);

            if (doc == null)
            {
                break;
            }

            list.Add(FromBsonDocument(doc));
        }

        return list;
    }

    /// <inheritdoc/>
    public async ValueTask MarkAsDispatchedAsync(
        IReadOnlyList<OutboxMessage> messages,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        var now = _timeProvider.GetUtcNow().UtcDateTime;
        var filter = BuildFencedMutationFilter(messages);

        if (_options.DeleteOnDispatch)
        {
            await _collection.DeleteManyAsync(filter, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            var update = Builders<BsonDocument>.Update
                .Set("state", 2)
                .Set("processed_at", now)
                .Set("updated_at", now)
                .Set("owner_id", BsonNull.Value);
            await _collection.UpdateManyAsync(filter, update, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc/>
    public async ValueTask MarkAsFailedAsync(
        IReadOnlyList<OutboxMessage> messages,
        string error,
        bool isDeadLetter = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        var now = _timeProvider.GetUtcNow().UtcDateTime;
        var filter = BuildFencedMutationFilter(messages);
        var targetState = isDeadLetter ? 4 : 3;

        var update = Builders<BsonDocument>.Update
            .Set("state", targetState)
            .Set("error", error)
            .Set("updated_at", now)
            .Set("owner_id", BsonNull.Value)
            .Inc("retry_count", 1);

        if (!isDeadLetter)
        {
            int maxObservedRetry = 0;
            for (int i = 0; i < messages.Count; i++)
            {
                if (messages[i].RetryCount > maxObservedRetry)
                {
                    maxObservedRetry = messages[i].RetryCount;
                }
            }

            double backoffSeconds = Math.Min(
                _options.MaxBackoffSeconds,
                Math.Pow(2, Math.Min(maxObservedRetry + 1, 11)) * 10.0);
            update = update.Set("deliver_at", now.AddSeconds(backoffSeconds));
        }

        await _collection.UpdateManyAsync(filter, update, cancellationToken: cancellationToken).ConfigureAwait(false);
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

        var now = _timeProvider.GetUtcNow().UtcDateTime;
        var filter = BuildFencedMutationFilter(messages);
        var update = Builders<BsonDocument>.Update.Set("updated_at", now);

        var result = await _collection.UpdateManyAsync(filter, update, cancellationToken: cancellationToken).ConfigureAwait(false);
        return (int)(result?.ModifiedCount ?? 0);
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

        var now = _timeProvider.GetUtcNow().UtcDateTime;
        var filter = BuildFencedMutationFilter(messages);
        var update = Builders<BsonDocument>.Update
            .Set("state", 0)
            .Set("updated_at", now)
            .Set("owner_id", BsonNull.Value);

        if (deliverAt.HasValue)
        {
            update = update.Set("deliver_at", deliverAt.Value.UtcDateTime);
        }

        await _collection.UpdateManyAsync(filter, update, cancellationToken: cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<int> ReclaimStaleMessagesAsync(
        TimeSpan staleTimeout,
        CancellationToken cancellationToken = default)
    {
        var now = _timeProvider.GetUtcNow().UtcDateTime;
        var cutoff = now - staleTimeout;
        int maxRetries = Math.Max(1, _options.MaxRetryCount);

        var deadLetterFilter = Builders<BsonDocument>.Filter.And(
            Builders<BsonDocument>.Filter.Eq("state", 1),
            Builders<BsonDocument>.Filter.Lte("updated_at", cutoff),
            Builders<BsonDocument>.Filter.Gte("retry_count", maxRetries - 1));

        var deadLetterUpdate = Builders<BsonDocument>.Update
            .Set("state", 4)
            .Set("updated_at", now)
            .Set("owner_id", BsonNull.Value)
            .Set("error", "Dead-lettered: Maximum retry limit exceeded during stale lease reclamation.")
            .Inc("retry_count", 1);

        var dlqResult = await _collection.UpdateManyAsync(deadLetterFilter, deadLetterUpdate, cancellationToken: cancellationToken).ConfigureAwait(false);

        var reclaimFilter = Builders<BsonDocument>.Filter.And(
            Builders<BsonDocument>.Filter.Eq("state", 1),
            Builders<BsonDocument>.Filter.Lte("updated_at", cutoff));

        var reclaimUpdate = Builders<BsonDocument>.Update
            .Set("state", 0)
            .Set("updated_at", now)
            .Set("owner_id", BsonNull.Value)
            .Inc("retry_count", 1);

        var reclaimResult = await _collection.UpdateManyAsync(reclaimFilter, reclaimUpdate, cancellationToken: cancellationToken).ConfigureAwait(false);
        return (int)((dlqResult?.ModifiedCount ?? 0) + (reclaimResult?.ModifiedCount ?? 0));
    }

    /// <inheritdoc/>
    public async ValueTask<long> GetPendingCountAsync(CancellationToken cancellationToken = default)
    {
        var filter = Builders<BsonDocument>.Filter.In("state", PendingAndFailedStates);
        return await _collection.CountDocumentsAsync(filter, cancellationToken: cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<OutboxMessage?> GetMessageAsync(Guid id, CancellationToken cancellationToken = default)
    {
        var filter = Builders<BsonDocument>.Filter.Eq("_id", id.ToString());
        var doc = await _collection.Find(filter).FirstOrDefaultAsync(cancellationToken).ConfigureAwait(false);
        return doc == null ? null : FromBsonDocument(doc);
    }

    /// <inheritdoc/>
    public ValueTask<OutboxMessage?> GetMessageAsync(
        Guid id,
        DateTimeOffset? createdAtHint,
        CancellationToken cancellationToken = default) =>
        GetMessageAsync(id, cancellationToken);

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

        var filter = Builders<BsonDocument>.Filter.And(
            Builders<BsonDocument>.Filter.Eq("state", 2),
            Builders<BsonDocument>.Filter.Lte("processed_at", cutoff.UtcDateTime));

        var cursor = await _collection.FindAsync(
            filter,
            new FindOptions<BsonDocument, BsonDocument>
            {
                Limit = batchSize,
                Projection = Builders<BsonDocument>.Projection.Include("_id")
            },
            cancellationToken).ConfigureAwait(false);

        if (cursor is not null)
        {
            var idsToDelete = new List<BsonValue>(batchSize);
            while (await cursor.MoveNextAsync(cancellationToken).ConfigureAwait(false))
            {
                if (cursor.Current is null)
                {
                    continue;
                }

                foreach (var doc in cursor.Current)
                {
                    if (doc.Contains("_id"))
                    {
                        idsToDelete.Add(doc["_id"]);
                    }
                }
            }

            if (idsToDelete.Count > 0)
            {
                var batchFilter = Builders<BsonDocument>.Filter.And(
                    Builders<BsonDocument>.Filter.Eq("state", 2),
                    Builders<BsonDocument>.Filter.In("_id", idsToDelete));
                var batchedResult = await _collection.DeleteManyAsync(batchFilter, cancellationToken).ConfigureAwait(false);
                return (int)(batchedResult?.DeletedCount ?? 0);
            }
        }

        var fallbackResult = await _collection.DeleteManyAsync(filter, cancellationToken).ConfigureAwait(false);
        return (int)(fallbackResult?.DeletedCount ?? 0);
    }

    private FilterDefinition<BsonDocument> BuildFencedMutationFilter(IReadOnlyList<OutboxMessage> messages)
    {
        var stateAndOwnerFilter = Builders<BsonDocument>.Filter.And(
            Builders<BsonDocument>.Filter.Eq("state", 1),
            Builders<BsonDocument>.Filter.Or(
                Builders<BsonDocument>.Filter.Eq("owner_id", _options.InstanceId),
                Builders<BsonDocument>.Filter.Eq("owner_id", BsonNull.Value),
                Builders<BsonDocument>.Filter.Exists("owner_id", false)));

        bool anyPositiveFence = false;
        long firstFence = messages[0].FencingToken;
        bool uniformFence = true;

        for (int i = 0; i < messages.Count; i++)
        {
            long f = messages[i].FencingToken;
            if (f > 0)
            {
                anyPositiveFence = true;
            }

            if (f != firstFence)
            {
                uniformFence = false;
            }
        }

        if (!anyPositiveFence)
        {
            var ids = messages.Select(m => m.Id.ToString()).ToList();
            return Builders<BsonDocument>.Filter.And(
                Builders<BsonDocument>.Filter.In("_id", ids),
                stateAndOwnerFilter);
        }

        if (uniformFence)
        {
            var ids = messages.Select(m => m.Id.ToString()).ToList();
            return Builders<BsonDocument>.Filter.And(
                Builders<BsonDocument>.Filter.In("_id", ids),
                Builders<BsonDocument>.Filter.Eq("fencing_token", firstFence),
                stateAndOwnerFilter);
        }

        var perMessageFilters = new List<FilterDefinition<BsonDocument>>(messages.Count);
        for (int i = 0; i < messages.Count; i++)
        {
            var m = messages[i];
            perMessageFilters.Add(m.FencingToken > 0
                ? Builders<BsonDocument>.Filter.And(
                    Builders<BsonDocument>.Filter.Eq("_id", m.Id.ToString()),
                    Builders<BsonDocument>.Filter.Eq("fencing_token", m.FencingToken))
                : Builders<BsonDocument>.Filter.Eq("_id", m.Id.ToString()));
        }

        return Builders<BsonDocument>.Filter.And(
            Builders<BsonDocument>.Filter.Or(perMessageFilters),
            stateAndOwnerFilter);
    }

    private static MongoDbTransactionContext ValidateActiveTransaction(IOutboxTransactionContext transaction)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        if (transaction is not MongoDbTransactionContext mongoTx || mongoTx.Session is null)
        {
            throw new InvalidOperationException(
                "MongoDbOutboxRepository requires a valid MongoDbTransactionContext wrapping an active IClientSessionHandle.");
        }

        if (!mongoTx.Session.IsInTransaction)
        {
            throw new InvalidOperationException(
                "The supplied MongoDB client session does not have an active transaction (Session.IsInTransaction == false). Call session.StartTransaction() before storing outbox messages.");
        }

        return mongoTx;
    }

    private static BsonDocument ToBsonDocument(OutboxMessage msg)
    {
        var doc = new BsonDocument
        {
            ["_id"] = msg.Id.ToString(),
            ["message_type"] = msg.MessageType,
            ["payload"] = msg.Payload.ToArray(),
            ["correlation_id"] = msg.CorrelationId is not null ? (BsonValue)msg.CorrelationId : BsonNull.Value,
            ["causation_id"] = msg.CausationId is not null ? (BsonValue)msg.CausationId : BsonNull.Value,
            ["headers"] = msg.Headers.ToArray(),
            ["created_at"] = msg.CreatedAt.UtcDateTime,
            ["updated_at"] = msg.CreatedAt.UtcDateTime,
            ["state"] = (int)msg.Status,
            ["retry_count"] = msg.RetryCount,
            ["fencing_token"] = msg.FencingToken
        };

        if (msg.DeliverAt.HasValue)
        {
            doc["deliver_at"] = msg.DeliverAt.Value.UtcDateTime;
        }

        if (msg.ProcessedAt.HasValue)
        {
            doc["processed_at"] = msg.ProcessedAt.Value.UtcDateTime;
        }

        if (!string.IsNullOrEmpty(msg.Error))
        {
            doc["error"] = msg.Error;
        }

        if (!string.IsNullOrEmpty(msg.TenantId))
        {
            doc["tenant_id"] = msg.TenantId;
        }

        if (!string.IsNullOrEmpty(msg.CompanyId))
        {
            doc["company_id"] = msg.CompanyId;
        }

        return doc;
    }

    private OutboxMessage FromBsonDocument(BsonDocument doc)
    {
        var id = Guid.Parse(doc["_id"].AsString);
        var messageType = doc.Contains("message_type") && !doc["message_type"].IsBsonNull ? doc["message_type"].AsString : string.Empty;
        var payloadBytes = doc.Contains("payload") && doc["payload"].IsBsonBinaryData
            ? doc["payload"].AsBsonBinaryData.Bytes
            : EmptyBytes;

        string? correlationId = doc.Contains("correlation_id") && !doc["correlation_id"].IsBsonNull
            ? doc["correlation_id"].AsString
            : null;
        if (correlationId == "BsonNull")
        {
            correlationId = null;
        }

        string? causationId = doc.Contains("causation_id") && !doc["causation_id"].IsBsonNull
            ? doc["causation_id"].AsString
            : null;
        if (causationId == "BsonNull")
        {
            causationId = null;
        }

        var headersBytes = doc.Contains("headers") && doc["headers"].IsBsonBinaryData
            ? doc["headers"].AsBsonBinaryData.Bytes
            : EmptyBytes;

        var createdAt = doc.Contains("created_at") && !doc["created_at"].IsBsonNull
            ? new DateTimeOffset(doc["created_at"].ToUniversalTime(), TimeSpan.Zero)
            : _timeProvider.GetUtcNow();

        DateTimeOffset? processedAt = doc.Contains("processed_at") && !doc["processed_at"].IsBsonNull
            ? new DateTimeOffset(doc["processed_at"].ToUniversalTime(), TimeSpan.Zero)
            : null;

        DateTimeOffset? deliverAt = doc.Contains("deliver_at") && !doc["deliver_at"].IsBsonNull
            ? new DateTimeOffset(doc["deliver_at"].ToUniversalTime(), TimeSpan.Zero)
            : null;

        var state = doc.Contains("state") && !doc["state"].IsBsonNull ? (OutboxMessageStatus)doc["state"].AsInt32 : OutboxMessageStatus.Pending;
        var retryCount = doc.Contains("retry_count") && !doc["retry_count"].IsBsonNull ? doc["retry_count"].AsInt32 : 0;
        var fencingToken = doc.Contains("fencing_token") && !doc["fencing_token"].IsBsonNull ? doc["fencing_token"].ToInt64() : 0L;
        string? error = doc.Contains("error") && !doc["error"].IsBsonNull ? doc["error"].AsString : null;

        string? tenantId = doc.Contains("tenant_id") && !doc["tenant_id"].IsBsonNull
            ? doc["tenant_id"].AsString
            : null;

        string? companyId = doc.Contains("company_id") && !doc["company_id"].IsBsonNull
            ? doc["company_id"].AsString
            : null;

        return new OutboxMessage(
            id,
            messageType,
            payloadBytes,
            correlationId,
            causationId,
            headersBytes,
            createdAt,
            processedAt,
            deliverAt,
            state,
            retryCount,
            error)
        {
            TenantId = tenantId,
            CompanyId = companyId,
            FencingToken = fencingToken
        };
    }
}
