// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Sample.OrderService.Domain.Aggregates.OrderAggregate;
using Sample.OrderService.Infrastructure;
using Sample.OrderService.Support;

namespace Sample.OrderService.Levels;

public sealed class Level00_ConceptualFoundation : ILevel
{
    public int LevelNumber => 0;
    public string Title => "Conceptual & Invariant Foundation (Dual-Write vs. Transactional Atomicity)";

    public async Task RunAsync()
    {
        Console.WriteLine("[Level 00] Problem: Dual-write decouples DB state persistence from broker publication.");
        Console.WriteLine("[Level 00] Invariant: An integration event must never exist if its originating transaction rolls back.");

        await using var harness = await SqliteRuntimeHarness.CreateAsync();

        var services = new ServiceCollection();
        services.AddLogging(b => b.SetMinimumLevel(LogLevel.Warning));
        services.AddSingleton<IBrokerPublisher, ConsoleBrokerPublisher>();
        services.AddOutbox(options =>
        {
            options.UseSerializer(new NativeAotJsonSerializer(OutboxJsonContext.Default));
            options.UseTypeResolver(new InMemoryMessageTypeResolver(
            [
                ("order.created.v1", typeof(OrderCreatedEvent))
            ]));
            options.Configure(s =>
            {
                s.AddSingleton<IOutboxRepository>(_ => harness.CreateOutboxRepository());
                s.AddSingleton<IDeadLetterRepository>(_ => harness.CreateDeadLetterRepository());
            });
        });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutbox>();
        var repo = provider.GetRequiredService<IOutboxRepository>();

        // 1. Rolled-back transaction: event is NOT persisted in the outbox table
        await using (var conn = await harness.OpenConnectionAsync())
        await using (var tx = await conn.BeginTransactionAsync())
        {
            var abortedEvent = new OrderCreatedEvent(Guid.NewGuid(), "CUST-ABORT", 99m, DateTimeOffset.UtcNow);
            await outbox.StoreAsync(abortedEvent, tx.ToOutboxContext(), CancellationToken.None);
            await tx.RollbackAsync();
        }

        long afterRollback = await repo.GetPendingCountAsync();
        if (afterRollback != 0)
        {
            throw new InvalidOperationException($"Expected 0 pending messages after rollback, found {afterRollback}.");
        }

        // 2. Committed transaction: event IS atomically persisted
        await using (var conn = await harness.OpenConnectionAsync())
        await using (var tx = await conn.BeginTransactionAsync())
        {
            var committedEvent = new OrderCreatedEvent(Guid.NewGuid(), "CUST-COMMIT", 199m, DateTimeOffset.UtcNow);
            await outbox.StoreAsync(committedEvent, tx.ToOutboxContext(), CancellationToken.None);
            await tx.CommitAsync();
        }

        long afterCommit = await repo.GetPendingCountAsync();
        if (afterCommit != 1)
        {
            throw new InvalidOperationException($"Expected 1 pending message after commit, found {afterCommit}.");
        }

        Console.WriteLine($"[Level 00] Verified atomicity: pending after rollback={afterRollback}, after commit={afterCommit}.");
    }
}
