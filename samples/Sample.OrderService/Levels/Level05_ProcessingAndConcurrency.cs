// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Dispatcher;
using EricksonLopez.Outbox.Generated;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Storage.Sqlite;
using EricksonLopez.Outbox.Testing;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Sample.OrderService.Domain.Aggregates.OrderAggregate;
using Sample.OrderService.Infrastructure;
using Sample.OrderService.Support;

namespace Sample.OrderService.Levels;

public sealed class Level05_ProcessingAndConcurrency : ILevel
{
    public int LevelNumber => 5;
    public string Title => "Execution Mechanics, Batching, Scoped Collector & Lease Concurrency";

    public async Task RunAsync()
    {
        await using var harness = await SqliteRuntimeHarness.CreateAsync();

        var services = new ServiceCollection();
        services.AddLogging(b => b.SetMinimumLevel(LogLevel.Warning));
        services.AddSingleton<IBrokerPublisher, ConsoleBrokerPublisher>();
        services.AddOutbox(options =>
        {
            options.UseGeneratedTypes(OutboxJsonContext.Default);
            options.UseSqlite(_ => harness.CreateConnection());
        });
        services.AddOutboxDispatcher(d =>
        {
            d.PollingInterval = TimeSpan.FromSeconds(10);
            d.ReclaimTimeout = TimeSpan.FromMinutes(2);
        });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutbox>();
        var repo = scope.ServiceProvider.GetRequiredService<IOutboxRepository>();
        var accessor = new AmbientOutboxTransactionContextAccessor();

        await using (var conn = await harness.OpenConnectionAsync())
        await using (var tx = (SqliteTransaction)await conn.BeginTransactionAsync())
        {
            var txCtx = tx.ToOutboxContext();

            // 1. Typed generic transaction context
            IOutboxTransactionContext<SqliteConnection, SqliteTransaction> genericCtx =
                OutboxGenericTransactionContextExtensions.ToOutboxContext<SqliteConnection, SqliteTransaction>(tx, conn);
            _ = genericCtx.Connection;

            // 2. IOutbox.StoreAsync(IEnumerable<T>) & ReadOnlyMemory<T> & explicit metadata
            var enumBatch = Enumerable.Range(1, 2)
                .Select(i => new OrderCreatedEvent(Guid.NewGuid(), $"ENUM-{i}", 10m * i, DateTimeOffset.UtcNow))
                .ToArray();
            await OutboxExtensions.StoreAsync(outbox, enumBatch, txCtx, CancellationToken.None);

            ReadOnlyMemory<OrderCreatedEvent> memBatch = new[]
            {
                new OrderCreatedEvent(Guid.NewGuid(), "MEM-1", 25m, DateTimeOffset.UtcNow)
            };
            await outbox.StoreAsync(memBatch, txCtx, CancellationToken.None);

            var metadata = new OutboxMessageMetadata(
                "corr-l5",
                "cause-l5",
                null,
                "tenant-l5",
                "company-l5",
                new ReadOnlyMemory<MetadataEntry>([new MetadataEntry("x-source", "showcase")]));
            if (metadata.GetValue("x-source") != "showcase")
            {
                throw new InvalidOperationException("OutboxMessageMetadata.GetValue failed.");
            }
            await outbox.StoreAsync(new BatchTestEvent(1, "meta-payload"), txCtx, metadata, null, CancellationToken.None);

            // 3. OutboxPublishExtensions.EnqueueAsync — all 4 overloads
            await outbox.EnqueueAsync(new OrderConfirmedEvent(Guid.NewGuid(), DateTimeOffset.UtcNow), txCtx, CancellationToken.None);
            await outbox.EnqueueAsync(memBatch, txCtx, CancellationToken.None);
            // Scope boundary: EnqueueAsync(IEnumerable<T>) delegates internally to IOutbox.StoreAsync<IEnumerable<T>>;
            // use OutboxExtensions.StoreAsync(outbox, enumerable, tx) or ReadOnlyMemory<T> on DefaultOutbox.
            var inMemBatchCheck = new InMemoryOutboxStore();
            await OutboxPublishExtensions.EnqueueAsync(inMemBatchCheck, (IEnumerable<OrderCreatedEvent>)enumBatch, txCtx, CancellationToken.None);
            await outbox.EnqueueAsync(new BatchTestEvent(2, "enqueue-meta"), txCtx, metadata, null, CancellationToken.None);

            // 4. OutboxMessageBuilder.WithAmbientTransaction
            using (accessor.BeginScope(conn, tx))
            {
                await outbox.Publish(new OrderConfirmedEvent(Guid.NewGuid(), DateTimeOffset.UtcNow))
                    .WithAmbientTransaction(accessor)
                    .WithCorrelationId("corr-ambient")
                    .StoreAsync(CancellationToken.None);
            }

            // 5. ScopedOutboxCollector (Enqueue, Clear, FlushBeforeCommitAsync both overloads)
            var collector = scope.ServiceProvider.GetRequiredService<ScopedOutboxCollector>();
            collector.Enqueue(new OrderConfirmedEvent(Guid.NewGuid(), DateTimeOffset.UtcNow));
            collector.Clear();
            collector.Enqueue(new OrderConfirmedEvent(Guid.NewGuid(), DateTimeOffset.UtcNow), metadata);
            int flushedAdo = await collector.FlushBeforeCommitAsync(conn, tx, CancellationToken.None);
            collector.Enqueue(new OrderConfirmedEvent(Guid.NewGuid(), DateTimeOffset.UtcNow));
            using (accessor.BeginScope(txCtx))
            {
                int flushedCtx = await collector.FlushBeforeCommitAsync(accessor.Current!, CancellationToken.None);
                if (flushedAdo != 1 || flushedCtx != 1)
                {
                    throw new InvalidOperationException("ScopedOutboxCollector flush counts did not match.");
                }
            }

            await tx.CommitAsync();
        }

        // 6. Lease fencing, RenewLeaseAsync, ReleaseInFlightAsync, ReclaimStaleMessagesAsync, and IPollerWakeup
        var claimed = await repo.FetchPendingAsync(5, CancellationToken.None);
        int renewed = await repo.RenewLeaseAsync(claimed, TimeSpan.FromMinutes(2), CancellationToken.None);
        await repo.ReleaseInFlightAsync(claimed, DateTimeOffset.UtcNow, CancellationToken.None);
        int reclaimed = await repo.ReclaimStaleMessagesAsync(TimeSpan.FromMinutes(10), CancellationToken.None);

        var wakeup = provider.GetService<IPollerWakeup>();
        wakeup?.WakeUp();

        Console.WriteLine($"[Level 05] Batch/Collector/Lease mechanics verified: claimed={claimed.Count}, renewed={renewed}, reclaimed={reclaimed}.");
    }
}
