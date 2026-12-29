// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Storage.MongoDb;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;
using MongoDB.Driver.Core.Clusters;
using MongoDB.Driver.Core.Connections;
using MongoDB.Driver.Core.Servers;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Storage.MongoDb;

public class MongoDbOutboxRepositoryTests
{
    private readonly IMongoDatabase _database;
    private readonly IMongoCollection<BsonDocument> _collection;

    public MongoDbOutboxRepositoryTests()
    {
        _database = Substitute.For<IMongoDatabase>();
        _collection = Substitute.For<IMongoCollection<BsonDocument>>();
        _database.GetCollection<BsonDocument>(Arg.Any<string>(), Arg.Any<MongoCollectionSettings>())
            .Returns(_collection);
    }

    [Theory]
    [InlineData(null, "messages")]
    [InlineData("", "outbox_messages")]
    [InlineData("outbox_messages", "outbox_messages")]
    [InlineData("custom_outbox_collection", "custom_outbox_collection")]
    public void Constructor_TableNameVariations(string? tableName, string expectedCollectionName)
    {
        var options = tableName == null ? null : Options.Create(new OutboxRuntimeOptions { TableName = tableName });
        _ = new MongoDbOutboxRepository(_database, options);

        _database.Received().GetCollection<BsonDocument>(expectedCollectionName, Arg.Any<MongoCollectionSettings>());
    }

    [Fact]
    public async Task InsertAsync_WithoutMongoTransaction_ThrowsInvalidOperationException()
    {
        var repo = new MongoDbOutboxRepository(_database);
        var created = DateTimeOffset.UtcNow.AddMinutes(-5);
        var deliver = DateTimeOffset.UtcNow.AddMinutes(5);
        var msg = new OutboxMessage(
            Guid.NewGuid(),
            "order.created",
            new byte[] { 1, 2, 3 },
            "corr-1",
            "caus-1",
            System.Text.Encoding.UTF8.GetBytes("{\"k\":\"v\"}"),
            created,
            null,
            deliver,
            OutboxMessageStatus.Pending,
            0,
            null)
        {
            TenantId = "tenant-42"
        };

        var tx = Substitute.For<IOutboxTransactionContext>();
        var act = async () => await repo.InsertAsync(msg, tx, CancellationToken.None);

        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task InsertAsync_WithMongoDbTransactionContext_CallsInsertOneWithSession()
    {
        var repo = new MongoDbOutboxRepository(_database);
        var processed = DateTimeOffset.UtcNow;
        var msg = new OutboxMessage(
            Guid.NewGuid(),
            "order.created",
            new byte[] { 1, 2 },
            null,
            null,
            ReadOnlyMemory<byte>.Empty,
            DateTimeOffset.UtcNow,
            processed,
            null,
            OutboxMessageStatus.Dispatched,
            1,
            "some error");

        var session = Substitute.For<IClientSessionHandle>();
        session.IsInTransaction.Returns(true);
        var mongoTx = new MongoDbTransactionContext(session);

        await repo.InsertAsync(msg, mongoTx, CancellationToken.None);

        await _collection.Received(1).InsertOneAsync(
            session,
            Arg.Is<BsonDocument>(doc =>
                doc["_id"].AsString == msg.Id.ToString() &&
                doc["state"].AsInt32 == 2 &&
                doc["retry_count"].AsInt32 == 1 &&
                doc["error"].AsString == "some error" &&
                doc.Contains("processed_at") &&
                doc["correlation_id"].IsBsonNull &&
                doc["causation_id"].IsBsonNull &&
                !doc.Contains("deliver_at") &&
                !doc.Contains("tenant_id")),
            Arg.Any<InsertOneOptions>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task InsertBatchAsync_WhenEmpty_ReturnsWithoutCallingCollection()
    {
        var repo = new MongoDbOutboxRepository(_database);
        var session = Substitute.For<IClientSessionHandle>();
        session.IsInTransaction.Returns(true);
        var tx = new MongoDbTransactionContext(session);

        await repo.InsertBatchAsync(ReadOnlyMemory<OutboxMessage>.Empty, tx, CancellationToken.None);

        await _collection.DidNotReceive().InsertManyAsync(
            Arg.Any<IClientSessionHandle>(),
            Arg.Any<IEnumerable<BsonDocument>>(),
            Arg.Any<InsertManyOptions>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task InsertBatchAsync_WithoutMongoTransaction_ThrowsInvalidOperationException()
    {
        var repo = new MongoDbOutboxRepository(_database);
        var msg1 = new OutboxMessage(Guid.NewGuid(), "type1", new byte[] { 1 }, null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var msg2 = new OutboxMessage(Guid.NewGuid(), "type2", new byte[] { 2 }, null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var messages = new[] { msg1, msg2 };

        var tx = Substitute.For<IOutboxTransactionContext>();
        var act = async () => await repo.InsertBatchAsync(messages, tx, CancellationToken.None);

        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task InsertBatchAsync_WithMongoDbTransactionContext_CallsInsertManyWithSession()
    {
        var repo = new MongoDbOutboxRepository(_database);
        var msg = new OutboxMessage(Guid.NewGuid(), "type1", new byte[] { 1 }, null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var messages = new[] { msg };

        var session = Substitute.For<IClientSessionHandle>();
        session.IsInTransaction.Returns(true);
        var mongoTx = new MongoDbTransactionContext(session);

        await repo.InsertBatchAsync(messages, mongoTx, CancellationToken.None);

        await _collection.Received(1).InsertManyAsync(
            session,
            Arg.Is<IEnumerable<BsonDocument>>(docs => docs.Count() == 1),
            Arg.Any<InsertManyOptions>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task MarkAsDispatchedAsync_WhenEmpty_DoesNothing()
    {
        var repo = new MongoDbOutboxRepository(_database);
        await repo.MarkAsDispatchedAsync(Array.Empty<OutboxMessage>(), CancellationToken.None);

        await _collection.DidNotReceive().DeleteManyAsync(Arg.Any<FilterDefinition<BsonDocument>>(), Arg.Any<CancellationToken>());
        await _collection.DidNotReceive().UpdateManyAsync(Arg.Any<FilterDefinition<BsonDocument>>(), Arg.Any<UpdateDefinition<BsonDocument>>(), Arg.Any<UpdateOptions>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task MarkAsDispatchedAsync_DeleteOnDispatchFalse_UpdatesStateToDispatched()
    {
        var options = Options.Create(new OutboxRuntimeOptions { DeleteOnDispatch = false });
        var repo = new MongoDbOutboxRepository(_database, options);
        var id = Guid.NewGuid();
        var msg = new OutboxMessage(id, "type", Array.Empty<byte>(), null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null);

        await repo.MarkAsDispatchedAsync(new[] { msg }, CancellationToken.None);

        await _collection.Received(1).UpdateManyAsync(
            Arg.Is<FilterDefinition<BsonDocument>>(f => f.Render().ToString().Contains(id.ToString())),
            Arg.Is<UpdateDefinition<BsonDocument>>(u =>
                u.Render()["$set"]["state"].AsInt32 == 2 &&
                u.Render()["$set"].AsBsonDocument.Contains("processed_at") &&
                u.Render()["$set"].AsBsonDocument.Contains("updated_at")),
            Arg.Any<UpdateOptions>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task MarkAsDispatchedAsync_DeleteOnDispatchTrue_DeletesMessages()
    {
        var options = Options.Create(new OutboxRuntimeOptions { DeleteOnDispatch = true });
        var repo = new MongoDbOutboxRepository(_database, options);
        var id = Guid.NewGuid();
        var msg = new OutboxMessage(id, "type", Array.Empty<byte>(), null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null);

        await repo.MarkAsDispatchedAsync(new[] { msg }, CancellationToken.None);

        await _collection.Received(1).DeleteManyAsync(
            Arg.Is<FilterDefinition<BsonDocument>>(f => f.Render().ToString().Contains(id.ToString())),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task MarkAsFailedAsync_WhenEmpty_DoesNothing()
    {
        var repo = new MongoDbOutboxRepository(_database);
        await repo.MarkAsFailedAsync(Array.Empty<OutboxMessage>(), "error", false, CancellationToken.None);

        await _collection.DidNotReceive().UpdateManyAsync(Arg.Any<FilterDefinition<BsonDocument>>(), Arg.Any<UpdateDefinition<BsonDocument>>(), Arg.Any<UpdateOptions>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task MarkAsFailedAsync_TransientFailure_UpdatesStateToFailed()
    {
        var repo = new MongoDbOutboxRepository(_database);
        var id = Guid.NewGuid();
        var msg = new OutboxMessage(id, "type", Array.Empty<byte>(), null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null);

        await repo.MarkAsFailedAsync(new[] { msg }, "network timeout", isDeadLetter: false, CancellationToken.None);

        await _collection.Received(1).UpdateManyAsync(
            Arg.Is<FilterDefinition<BsonDocument>>(f => f.Render().ToString().Contains(id.ToString())),
            Arg.Is<UpdateDefinition<BsonDocument>>(u =>
                u.Render()["$set"]["state"].AsInt32 == 3 &&
                u.Render()["$set"]["error"].AsString == "network timeout" &&
                u.Render()["$inc"]["retry_count"].AsInt32 == 1 &&
                u.Render()["$set"].AsBsonDocument.Contains("updated_at")),
            Arg.Any<UpdateOptions>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task MarkAsFailedAsync_DeadLetter_UpdatesStateToDeadLetter()
    {
        var repo = new MongoDbOutboxRepository(_database);
        var id = Guid.NewGuid();
        var msg = new OutboxMessage(id, "type", Array.Empty<byte>(), null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null);

        await repo.MarkAsFailedAsync(new[] { msg }, "fatal serialization error", isDeadLetter: true, CancellationToken.None);

        await _collection.Received(1).UpdateManyAsync(
            Arg.Is<FilterDefinition<BsonDocument>>(f => f.Render().ToString().Contains(id.ToString())),
            Arg.Is<UpdateDefinition<BsonDocument>>(u =>
                u.Render()["$set"]["state"].AsInt32 == 4 &&
                u.Render()["$set"]["error"].AsString == "fatal serialization error" &&
                u.Render()["$inc"]["retry_count"].AsInt32 == 1 &&
                u.Render()["$set"].AsBsonDocument.Contains("updated_at")),
            Arg.Any<UpdateOptions>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task ReclaimStaleMessagesAsync_CallsUpdateManyAndReturnsModifiedCount()
    {
        var repo = new MongoDbOutboxRepository(_database);
        var updateResult = Substitute.For<UpdateResult>();
        updateResult.ModifiedCount.Returns(7);
        var before = DateTime.UtcNow.Subtract(TimeSpan.FromMinutes(5));

        _collection.UpdateManyAsync(
            Arg.Is<FilterDefinition<BsonDocument>>(f =>
                f.Render()["state"].AsInt32 == 1 &&
                f.Render()["updated_at"].AsBsonDocument.Contains("$lte") &&
                f.Render()["updated_at"]["$lte"].ToUniversalTime() <= DateTime.UtcNow &&
                f.Render()["updated_at"]["$lte"].ToUniversalTime() >= before.AddSeconds(-1)),
            Arg.Is<UpdateDefinition<BsonDocument>>(u =>
                u.Render()["$set"]["state"].AsInt32 == 0 &&
                u.Render()["$set"].AsBsonDocument.Contains("updated_at")),
            Arg.Any<UpdateOptions>(),
            Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(updateResult));

        var reclaimed = await repo.ReclaimStaleMessagesAsync(TimeSpan.FromMinutes(5), CancellationToken.None);

        reclaimed.Should().Be(7);
    }

    [Fact]
    public async Task GetPendingCountAsync_CallsCountDocumentsAsyncWithPendingAndFailedFilter()
    {
        var repo = new MongoDbOutboxRepository(_database);
        _collection.CountDocumentsAsync(
            Arg.Is<FilterDefinition<BsonDocument>>(f =>
                f.Render()["state"]["$in"].AsBsonArray.Count == 2 &&
                f.Render()["state"]["$in"].AsBsonArray.Contains(0) &&
                f.Render()["state"]["$in"].AsBsonArray.Contains(3)),
            Arg.Any<CountOptions>(),
            Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(12L));

        var count = await repo.GetPendingCountAsync(CancellationToken.None);

        count.Should().Be(12L);
    }

    [Fact]
    public async Task PurgeDispatchedMessagesAsync_CallsDeleteManyWithStateAndCutoff()
    {
        var repo = new MongoDbOutboxRepository(_database);
        var deleteResult = Substitute.For<DeleteResult>();
        deleteResult.DeletedCount.Returns(25);
        var cutoff = DateTimeOffset.UtcNow.AddDays(-7);

        _collection.DeleteManyAsync(
            Arg.Is<FilterDefinition<BsonDocument>>(f =>
                f.Render()["state"].AsInt32 == 2 &&
                f.Render()["processed_at"].AsBsonDocument.Contains("$lte")),
            Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(deleteResult));

        var purged = await repo.PurgeDispatchedMessagesAsync(cutoff, 1000, CancellationToken.None);

        purged.Should().Be(25);
    }

    [Fact]
    public async Task FetchPendingAsync_WhenNoDocsReturned_ReturnsEmptyList()
    {
        var repo = new MongoDbOutboxRepository(_database);
        _collection.FindOneAndUpdateAsync(
            Arg.Any<FilterDefinition<BsonDocument>>(),
            Arg.Any<UpdateDefinition<BsonDocument>>(),
            Arg.Any<FindOneAndUpdateOptions<BsonDocument>>(),
            Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<BsonDocument>(null!));

        var result = await repo.FetchPendingAsync(10, CancellationToken.None);

        result.Should().BeEmpty();
    }

    [Fact]
    public async Task FetchPendingAsync_FetchesUpToBatchSizeDocs()
    {
        var repo = new MongoDbOutboxRepository(_database);
        var id1 = Guid.NewGuid();
        var id2 = Guid.NewGuid();
        var id3 = Guid.NewGuid();
        var now = DateTime.UtcNow;

        var doc1 = new BsonDocument
        {
            ["_id"] = id1.ToString(),
            ["message_type"] = "order.created",
            ["payload"] = new BsonBinaryData(new byte[] { 10, 20 }),
            ["correlation_id"] = "corr-1",
            ["causation_id"] = "caus-1",
            ["headers"] = new BsonBinaryData(new byte[] { 30, 40 }),
            ["created_at"] = now.AddDays(-10),
            ["state"] = 1,
            ["retry_count"] = 0,
            ["tenant_id"] = "t1"
        };
        var doc2 = new BsonDocument
        {
            ["_id"] = id2.ToString(),
            ["message_type"] = "order.shipped",
            ["payload"] = new BsonBinaryData(new byte[] { 50 }),
            ["state"] = 1,
            ["retry_count"] = 1
        };
        var doc3 = new BsonDocument
        {
            ["_id"] = id3.ToString(),
            ["message_type"] = "order.extra",
            ["created_at"] = now
        };

        _collection.FindOneAndUpdateAsync(
            Arg.Is<FilterDefinition<BsonDocument>>(f =>
                f.Render()["state"]["$in"].AsBsonArray.Contains(0) &&
                f.Render()["state"]["$in"].AsBsonArray.Contains(3) &&
                f.Render()["$or"].AsBsonArray.Count == 3 &&
                f.Render()["$or"].AsBsonArray[0]["deliver_at"].BsonType == BsonType.Null &&
                f.Render()["$or"].AsBsonArray[1]["deliver_at"]["$exists"].AsBoolean == false &&
                f.Render()["$or"].AsBsonArray[2]["deliver_at"].AsBsonDocument.Contains("$lte")),
            Arg.Is<UpdateDefinition<BsonDocument>>(u =>
                u.Render()["$set"]["state"].AsInt32 == 1 &&
                u.Render()["$set"].AsBsonDocument.Contains("updated_at")),
            Arg.Is<FindOneAndUpdateOptions<BsonDocument>>(opts =>
                opts.ReturnDocument == ReturnDocument.After &&
                opts.Sort != null &&
                opts.Sort.Render()["created_at"].AsInt32 == 1 &&
                opts.Sort.Render()["_id"].AsInt32 == 1),
            Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<BsonDocument>(doc1), Task.FromResult<BsonDocument>(doc2), Task.FromResult<BsonDocument>(doc3));

        var result = await repo.FetchPendingAsync(2, CancellationToken.None);

        result.Should().HaveCount(2);
        var msg1 = result[0];
        msg1.Id.Should().Be(id1);
        msg1.MessageType.Should().Be("order.created");
        msg1.CorrelationId.Should().Be("corr-1");
        msg1.CausationId.Should().Be("caus-1");
        msg1.TenantId.Should().Be("t1");
        msg1.Payload.ToArray().Should().Equal(new byte[] { 10, 20 });
        msg1.Headers.ToArray().Should().Equal(new byte[] { 30, 40 });
        msg1.CreatedAt.UtcDateTime.Should().BeCloseTo(now.AddDays(-10), TimeSpan.FromSeconds(1));
        msg1.Status.Should().Be(OutboxMessageStatus.InFlight);

        var msg2 = result[1];
        msg2.Id.Should().Be(id2);
        msg2.MessageType.Should().Be("order.shipped");
        msg2.CreatedAt.UtcDateTime.Should().BeCloseTo(DateTime.UtcNow, TimeSpan.FromSeconds(5));
        msg2.Status.Should().Be(OutboxMessageStatus.InFlight);
        msg2.RetryCount.Should().Be(1);
    }

    [Fact]
    public async Task GetMessageAsync_WhenFound_ReturnsMappedOutboxMessage()
    {
        var repo = new MongoDbOutboxRepository(_database);
        var id = Guid.NewGuid();
        var now = DateTime.UtcNow;
        var doc = new BsonDocument
        {
            ["_id"] = id.ToString(),
            ["message_type"] = "order.created",
            ["payload"] = new BsonBinaryData(new byte[] { 1, 2 }),
            ["correlation_id"] = "c1",
            ["causation_id"] = "c2",
            ["headers"] = new BsonBinaryData(new byte[] { 3, 4 }),
            ["created_at"] = now,
            ["processed_at"] = now,
            ["deliver_at"] = now,
            ["state"] = 2,
            ["retry_count"] = 1,
            ["error"] = "err",
            ["tenant_id"] = "t1"
        };

        var mockCursor = Substitute.For<IAsyncCursor<BsonDocument>>();
        mockCursor.MoveNextAsync(Arg.Any<CancellationToken>()).Returns(true, false);
        mockCursor.Current.Returns(new[] { doc });

        _collection.FindAsync(
            Arg.Is<FilterDefinition<BsonDocument>>(f => f.Render()["_id"].AsString == id.ToString()),
            Arg.Any<FindOptions<BsonDocument, BsonDocument>>(),
            Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(mockCursor));

        var msg = await repo.GetMessageAsync(id, CancellationToken.None);

        msg.Should().NotBeNull();
        msg!.Id.Should().Be(id);
        msg.MessageType.Should().Be("order.created");
        msg.CorrelationId.Should().Be("c1");
        msg.CausationId.Should().Be("c2");
        msg.TenantId.Should().Be("t1");
        msg.Status.Should().Be(OutboxMessageStatus.Dispatched);
        msg.RetryCount.Should().Be(1);
        msg.Error.Should().Be("err");
        msg.ProcessedAt.Should().NotBeNull();
        msg.DeliverAt.Should().NotBeNull();
    }

    [Fact]
    public async Task GetMessageAsync_WhenNotFound_ReturnsNull()
    {
        var repo = new MongoDbOutboxRepository(_database);
        var mockCursor = Substitute.For<IAsyncCursor<BsonDocument>>();
        mockCursor.MoveNextAsync(Arg.Any<CancellationToken>()).Returns(false);
        mockCursor.Current.Returns(Array.Empty<BsonDocument>());

        _collection.FindAsync(
            Arg.Any<FilterDefinition<BsonDocument>>(),
            Arg.Any<FindOptions<BsonDocument, BsonDocument>>(),
            Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(mockCursor));

        var msg = await repo.GetMessageAsync(Guid.NewGuid(), CancellationToken.None);

        msg.Should().BeNull();
    }

    [Fact]
    public async Task FetchPendingAsync_WithMinimalDocument_UsesDefaults()
    {
        var repo = new MongoDbOutboxRepository(_database);
        var id = Guid.NewGuid();
        var doc = new BsonDocument
        {
            ["_id"] = id.ToString()
        };

        _collection.FindOneAndUpdateAsync(
            Arg.Any<FilterDefinition<BsonDocument>>(),
            Arg.Any<UpdateDefinition<BsonDocument>>(),
            Arg.Any<FindOneAndUpdateOptions<BsonDocument>>(),
            Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<BsonDocument>(doc), Task.FromResult<BsonDocument>(null!));

        var result = await repo.FetchPendingAsync(1, CancellationToken.None);

        result.Should().HaveCount(1);
        var msg = result[0];
        msg.Id.Should().Be(id);
        msg.MessageType.Should().Be(string.Empty);
        msg.Payload.ToArray().Should().BeEmpty();
        msg.Headers.ToArray().Should().BeEmpty();
        msg.CorrelationId.Should().BeNull();
        msg.CausationId.Should().BeNull();
        msg.TenantId.Should().BeNull();
        msg.DeliverAt.Should().BeNull();
        msg.ProcessedAt.Should().BeNull();
        msg.Error.Should().BeNull();
        msg.Status.Should().Be(OutboxMessageStatus.Pending);
        msg.RetryCount.Should().Be(0);
    }

    [Fact]
    public async Task RenewLeaseAsync_And_ReleaseInFlightAsync_EnforceFencingTokenAndValidateArguments()
    {
        var repo = new MongoDbOutboxRepository(_database);

        Func<Task> actNull = async () => await repo.RenewLeaseAsync(null!, TimeSpan.FromSeconds(30));
        await actNull.Should().ThrowAsync<ArgumentNullException>();

        Func<Task> actZero = async () => await repo.RenewLeaseAsync(Array.Empty<OutboxMessage>(), TimeSpan.Zero);
        await actZero.Should().ThrowAsync<ArgumentOutOfRangeException>();

        (await repo.RenewLeaseAsync(Array.Empty<OutboxMessage>(), TimeSpan.FromSeconds(30))).Should().Be(0);

        var id = Guid.NewGuid();
        var fencedMsg = new OutboxMessage(
            id, "order.created", Array.Empty<byte>(), null, null, ReadOnlyMemory<byte>.Empty,
            DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.InFlight, 0, null)
        {
            FencingToken = 4L
        };

        var updateResult = Substitute.For<UpdateResult>();
        updateResult.ModifiedCount.Returns(1);

        _collection.UpdateManyAsync(
            Arg.Is<FilterDefinition<BsonDocument>>(f =>
                f.Render().ToString().Contains(id.ToString()) &&
                f.Render()["fencing_token"].AsInt64 == 4L &&
                f.Render()["state"].AsInt32 == 1),
            Arg.Is<UpdateDefinition<BsonDocument>>(u =>
                u.Render()["$set"].AsBsonDocument.Contains("updated_at")),
            Arg.Any<UpdateOptions>(),
            Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(updateResult));

        var renewed = await repo.RenewLeaseAsync([fencedMsg], TimeSpan.FromSeconds(30));
        renewed.Should().Be(1);

        var deliverAt = DateTimeOffset.UtcNow.AddMinutes(2);
        await repo.ReleaseInFlightAsync([fencedMsg], deliverAt);

        await _collection.Received(1).UpdateManyAsync(
            Arg.Is<FilterDefinition<BsonDocument>>(f =>
                f.Render().ToString().Contains(id.ToString()) &&
                f.Render()["fencing_token"].AsInt64 == 4L),
            Arg.Is<UpdateDefinition<BsonDocument>>(u =>
                u.Render()["$set"]["state"].AsInt32 == 0 &&
                u.Render()["$set"].AsBsonDocument.Contains("updated_at") &&
                u.Render()["$set"]["owner_id"].IsBsonNull &&
                u.Render()["$set"].AsBsonDocument.Contains("deliver_at")),
            Arg.Any<UpdateOptions>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task AllRemainingMongoPaths_GuardsFilterUpdatesMixedFencingPurgeAndBsonRoundtrip_Verified()
    {
        var clock = new StubTimeProvider(new DateTimeOffset(2026, 12, 12, 12, 0, 0, TimeSpan.Zero));
        var opts = Options.Create(new OutboxRuntimeOptions
        {
            InstanceId = "mongo-w1",
            DeleteOnDispatch = false,
            MaxMessageAge = TimeSpan.FromMinutes(30),
            MaxBackoffSeconds = 100000,
            MaxRetryCount = 0
        });
        var repo = new MongoDbOutboxRepository(_database, opts, clock);

        // Null guards & non-positive limits
        var session = Substitute.For<IClientSessionHandle>();
        session.IsInTransaction.Returns(true);
        var tx = new MongoDbTransactionContext(session);

        await Assert.ThrowsAsync<ArgumentNullException>(() => repo.InsertAsync(null!, tx).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => repo.MarkAsDispatchedAsync(null!).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => repo.MarkAsFailedAsync(null!, "e").AsTask());
        var renewZero = await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => repo.RenewLeaseAsync(Array.Empty<OutboxMessage>(), TimeSpan.Zero).AsTask());
        renewZero.Message.Should().Contain("greater than TimeSpan.Zero");
        await Assert.ThrowsAsync<ArgumentNullException>(() => repo.ReleaseInFlightAsync(null!).AsTask());
        await repo.ReleaseInFlightAsync(Array.Empty<OutboxMessage>());

        (await repo.FetchPendingAsync(0)).Should().BeEmpty();
        (await repo.FetchPendingAsync(-1)).Should().BeEmpty();
        (await repo.PurgeDispatchedMessagesAsync(clock.GetUtcNow(), 0)).Should().Be(0);
        (await repo.PurgeDispatchedMessagesAsync(clock.GetUtcNow(), -1)).Should().Be(0);
        await _collection.DidNotReceive().FindOneAndUpdateAsync(Arg.Any<FilterDefinition<BsonDocument>>(), Arg.Any<UpdateDefinition<BsonDocument>>(), Arg.Any<FindOneAndUpdateOptions<BsonDocument>>(), Arg.Any<CancellationToken>());
        await _collection.DidNotReceive().FindAsync(Arg.Any<FilterDefinition<BsonDocument>>(), Arg.Any<FindOptions<BsonDocument, BsonDocument>>(), Arg.Any<CancellationToken>());

        // InsertAsync: all fields + DuplicateKey ignored + other WriteError rethrown
        var fullMsg = new OutboxMessage(
            Guid.NewGuid(), "order.full", new byte[] { 1, 2 }, "corr", "caus", new byte[] { 3, 4 },
            clock.GetUtcNow(), clock.GetUtcNow().AddMinutes(1), clock.GetUtcNow().AddMinutes(2),
            OutboxMessageStatus.Pending, 1, "prev-err")
        {
            TenantId = "t1",
            CompanyId = "c1",
            FencingToken = 7L
        };

        await repo.InsertAsync(fullMsg, tx);
        await _collection.Received(1).InsertOneAsync(session, Arg.Is<BsonDocument>(d =>
            d["message_type"].AsString == "order.full" &&
            d["payload"].AsBsonBinaryData.Bytes.Length == 2 &&
            d["correlation_id"].AsString == "corr" &&
            d["causation_id"].AsString == "caus" &&
            d["headers"].AsBsonBinaryData.Bytes.Length == 2 &&
            d.Contains("created_at") && d.Contains("updated_at") &&
            d["fencing_token"].AsInt64 == 7L &&
            d.Contains("deliver_at") && d.Contains("processed_at") &&
            d["error"].AsString == "prev-err" &&
            d["tenant_id"].AsString == "t1" &&
            d["company_id"].AsString == "c1"), null, Arg.Any<CancellationToken>());

        var minMsg = new OutboxMessage(Guid.NewGuid(), "min", Array.Empty<byte>(), null, null, Array.Empty<byte>(), clock.GetUtcNow(), null, null, 0, 0, null);
        await repo.InsertAsync(minMsg, tx);
        await _collection.Received(1).InsertOneAsync(session, Arg.Is<BsonDocument>(d =>
            d["_id"].AsString == minMsg.Id.ToString() &&
            d["correlation_id"].IsBsonNull &&
            d["causation_id"].IsBsonNull &&
            !d.Contains("tenant_id") && !d.Contains("company_id")), null, Arg.Any<CancellationToken>());

        var dupEx = CreateMongoWriteException(ServerErrorCategory.DuplicateKey);
        _collection.InsertOneAsync(session, Arg.Any<BsonDocument>(), null, Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromException(dupEx));
        await repo.InsertAsync(minMsg, tx); // must not throw

        var fatalWriteEx = CreateMongoWriteException(ServerErrorCategory.Uncategorized);
        _collection.InsertOneAsync(session, Arg.Any<BsonDocument>(), null, Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromException(fatalWriteEx));
        await Assert.ThrowsAsync<MongoWriteException>(() => repo.InsertAsync(minMsg, tx).AsTask());

        await repo.InsertBatchAsync(new[] { minMsg }, tx);
        await _collection.Received(1).InsertManyAsync(
            session,
            Arg.Any<IEnumerable<BsonDocument>>(),
            Arg.Is<InsertManyOptions>(o => !o.IsOrdered),
            Arg.Any<CancellationToken>());

        // FetchPendingAsync verifies filter, sort, update + BsonNull strings + all decoded fields
        var fetchedDoc = new BsonDocument
        {
            ["_id"] = fullMsg.Id.ToString(),
            ["message_type"] = "order.full",
            ["payload"] = new byte[] { 1 },
            ["correlation_id"] = "BsonNull",
            ["causation_id"] = "BsonNull",
            ["headers"] = new byte[] { 2 },
            ["created_at"] = clock.GetUtcNow().UtcDateTime,
            ["state"] = 1,
            ["retry_count"] = 2,
            ["fencing_token"] = 9L,
            ["company_id"] = "comp-9"
        };
        _collection.FindOneAndUpdateAsync(
            Arg.Is<FilterDefinition<BsonDocument>>(f =>
                f.Render().ToString().Contains("2026-12-12T11:30:00Z") &&
                f.Render().ToString().Contains("deliver_at")),
            Arg.Is<UpdateDefinition<BsonDocument>>(u =>
                u.Render()["$set"]["owner_id"].AsString == "mongo-w1" &&
                u.Render()["$inc"]["fencing_token"].AsInt64 == 1L),
            Arg.Is<FindOneAndUpdateOptions<BsonDocument>>(o =>
                o.Sort != null &&
                o.Sort.Render()["created_at"].AsInt32 == 1 &&
                o.Sort.Render()["_id"].AsInt32 == 1),
            Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(fetchedDoc), Task.FromResult<BsonDocument>(null!));

        var fetched = await repo.FetchPendingAsync(5);
        fetched.Should().ContainSingle();
        fetched[0].CorrelationId.Should().BeNull();
        fetched[0].CausationId.Should().BeNull();
        fetched[0].FencingToken.Should().Be(9L);
        fetched[0].CompanyId.Should().Be("comp-9");

        // MarkAsDispatchedAsync (DeleteOnDispatch=false) sets owner_id: BsonNull & covers mixed fencing (0 and >0) + wildcard-only + uniform-fence
        var mixedZero = fullMsg with { Id = Guid.NewGuid(), FencingToken = 0 };
        var mixedPos = fullMsg with { Id = Guid.NewGuid(), FencingToken = 5 };
        await repo.MarkAsDispatchedAsync(new[] { mixedZero, mixedPos });
        await _collection.Received(1).UpdateManyAsync(
            Arg.Is<FilterDefinition<BsonDocument>>(f =>
                f.Render()["$and"].AsBsonArray.Any(e =>
                    e.AsBsonDocument.Contains("$or") &&
                    e["$or"].AsBsonArray.Count == 2 &&
                    !e["$or"][0].AsBsonDocument.Contains("fencing_token") &&
                    e["$or"][0]["_id"].AsString == mixedZero.Id.ToString() &&
                    e["$or"][1].AsBsonDocument["fencing_token"].AsInt64 == 5L) &&
                f.Render().ToString().Contains("\"owner_id\" : \"mongo-w1\"") &&
                f.Render().ToString().Contains("\"owner_id\" : null") &&
                f.Render().ToString().Contains("\"owner_id\" : { \"$exists\" : false }")),
            Arg.Is<UpdateDefinition<BsonDocument>>(u =>
                u.Render()["$set"]["state"].AsInt32 == 2 &&
                u.Render()["$set"]["owner_id"].IsBsonNull),
            Arg.Any<UpdateOptions>(),
            Arg.Any<CancellationToken>());

        // MarkAsFailedAsync: descending mixed retry counts [5, 2] -> MaxObserved=5 -> 2^6 * 10 = 640s (distinct from 4!)
        var expectedDeliver640 = clock.GetUtcNow().UtcDateTime.AddSeconds(Math.Pow(2, 6) * 10.0);
        await repo.MarkAsFailedAsync(new[] { fullMsg with { RetryCount = 5 }, fullMsg with { RetryCount = 2 } }, "err-fail", isDeadLetter: false);
        await _collection.Received(1).UpdateManyAsync(
            Arg.Any<FilterDefinition<BsonDocument>>(),
            Arg.Is<UpdateDefinition<BsonDocument>>(u =>
                u.Render()["$set"]["state"].AsInt32 == 3 &&
                u.Render()["$set"]["owner_id"].IsBsonNull &&
                u.Render()["$set"]["deliver_at"].ToUniversalTime() == expectedDeliver640),
            Arg.Any<UpdateOptions>(),
            Arg.Any<CancellationToken>());

        await repo.MarkAsFailedAsync(new[] { fullMsg with { FencingToken = 0 } }, "fatal-err", isDeadLetter: true);
        await _collection.Received(1).UpdateManyAsync(
            Arg.Is<FilterDefinition<BsonDocument>>(f =>
                f.Render().ToString().Contains("\"_id\" : { \"$in\"") &&
                !f.Render().ToString().Contains("fencing_token")),
            Arg.Is<UpdateDefinition<BsonDocument>>(u =>
                u.Render()["$set"]["state"].AsInt32 == 4 &&
                !u.Render()["$set"].AsBsonDocument.Contains("deliver_at")),
            Arg.Any<UpdateOptions>(),
            Arg.Any<CancellationToken>());

        // ReclaimStaleMessagesAsync verifies Math.Max(1, MaxRetryCount=0) => retry_count >= 0 + exact updated_at/state/error keys
        var reclaimRes = Substitute.For<UpdateResult>();
        reclaimRes.ModifiedCount.Returns(2);
        var expectedCutoff = clock.GetUtcNow().UtcDateTime - TimeSpan.FromMinutes(5);
        _collection.UpdateManyAsync(
            Arg.Is<FilterDefinition<BsonDocument>>(f =>
                f.Render().Contains("retry_count") &&
                f.Render()["retry_count"]["$gte"].AsInt32 == 0 &&
                f.Render()["state"].AsInt32 == 1 &&
                f.Render()["updated_at"]["$lte"].ToUniversalTime() == expectedCutoff),
            Arg.Is<UpdateDefinition<BsonDocument>>(u =>
                u.Render()["$set"]["state"].AsInt32 == 4 &&
                u.Render()["$set"].AsBsonDocument.Contains("updated_at") &&
                u.Render()["$set"]["owner_id"].IsBsonNull &&
                u.Render()["$set"]["error"].AsString.Contains("Dead-lettered:") &&
                u.Render()["$inc"]["retry_count"].AsInt32 == 1),
            Arg.Any<UpdateOptions>(),
            Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(reclaimRes));
        _collection.UpdateManyAsync(
            Arg.Is<FilterDefinition<BsonDocument>>(f =>
                !f.Render().Contains("retry_count") &&
                f.Render().Contains("state") &&
                f.Render()["state"].AsInt32 == 1),
            Arg.Is<UpdateDefinition<BsonDocument>>(u =>
                u.Render()["$set"]["state"].AsInt32 == 0 &&
                u.Render()["$set"].AsBsonDocument.Contains("updated_at") &&
                u.Render()["$set"]["owner_id"].IsBsonNull &&
                u.Render()["$inc"]["retry_count"].AsInt32 == 1),
            Arg.Any<UpdateOptions>(),
            Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(reclaimRes));
        (await repo.ReclaimStaleMessagesAsync(TimeSpan.FromMinutes(5))).Should().Be(4);

        // PurgeDispatchedMessagesAsync with FakeCursor (consistently returns null for Current on batch 1, docs on batch 2) + Projection._id check + null cursor fallback
        var delId = Guid.NewGuid().ToString();
        var cursor = new FakeAsyncCursor(new BsonDocument("no_id", 1), new BsonDocument("_id", delId));
        var delResult = Substitute.For<DeleteResult>();
        delResult.DeletedCount.Returns(1);

        _collection.FindAsync(
            Arg.Any<FilterDefinition<BsonDocument>>(),
            Arg.Is<FindOptions<BsonDocument, BsonDocument>>(o =>
                o.Limit == 50 &&
                o.Projection != null &&
                o.Projection.Render().Contains("_id")),
            Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<IAsyncCursor<BsonDocument>>(cursor), Task.FromResult<IAsyncCursor<BsonDocument>>(null!));
        _collection.DeleteManyAsync(Arg.Any<FilterDefinition<BsonDocument>>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(delResult));

        (await repo.PurgeDispatchedMessagesAsync(clock.GetUtcNow(), 50)).Should().Be(1);
        await _collection.Received(1).DeleteManyAsync(
            Arg.Is<FilterDefinition<BsonDocument>>(f =>
                f.Render()["state"].AsInt32 == 2 &&
                f.Render().Contains("_id") &&
                f.Render()["_id"]["$in"].AsBsonArray.Contains(delId)),
            Arg.Any<CancellationToken>());

        // Null cursor fallback calls DeleteManyAsync directly
        (await repo.PurgeDispatchedMessagesAsync(clock.GetUtcNow(), 50)).Should().Be(1);
    }

    private sealed class FakeAsyncCursor(params BsonDocument[] docs) : IAsyncCursor<BsonDocument>
    {
        private int _step;
        public IEnumerable<BsonDocument> Current => _step == 1 ? null! : (_step == 2 ? docs : Array.Empty<BsonDocument>());
        public bool MoveNext(CancellationToken cancellationToken = default) => ++_step <= 2;
        public Task<bool> MoveNextAsync(CancellationToken cancellationToken = default) => Task.FromResult(MoveNext(cancellationToken));
        public void Dispose() { }
    }

    private sealed class StubTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => utcNow;
    }

    private static MongoWriteException CreateMongoWriteException(ServerErrorCategory category)
    {
        var writeError = (WriteError)System.Runtime.CompilerServices.RuntimeHelpers.GetUninitializedObject(typeof(WriteError));
        foreach (var field in typeof(WriteError).GetFields(System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic))
        {
            if (field.FieldType == typeof(ServerErrorCategory))
            {
                field.SetValue(writeError, category);
            }
        }

        return new MongoWriteException(
            new ConnectionId(new ServerId(new ClusterId(), new System.Net.DnsEndPoint("localhost", 27017))),
            writeError,
            null,
            null);
    }
}
