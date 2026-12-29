// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Generated;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Serialization;
using EricksonLopez.Outbox.Storage.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Sample.OrderService.Domain.Aggregates.OrderAggregate;
using Sample.OrderService.Infrastructure;
using Sample.OrderService.Support;

namespace Sample.OrderService.Levels;

public sealed class Level01_QuickStart : ILevel
{
    public int LevelNumber => 1;
    public string Title => "Quick Start (Minimal DI, StoreAsync & Manual Dispatch)";

    public async Task RunAsync()
    {
        await using var harness = await SqliteRuntimeHarness.CreateAsync();

        var services = new ServiceCollection();
        services.AddLogging(b => b.SetMinimumLevel(LogLevel.Warning));
        services.AddSingleton<IBrokerPublisher, ConsoleBrokerPublisher>();
        services.AddScoped<ManualOutboxDispatcher>();
        services.AddOutbox(options =>
        {
            options.UseGeneratedTypes(OutboxJsonContext.Default);
            options.UseSqlite(_ => harness.CreateConnection());
        });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutbox>();
        var repo = scope.ServiceProvider.GetRequiredService<IOutboxRepository>();
        var dispatcher = scope.ServiceProvider.GetRequiredService<ManualOutboxDispatcher>();

        await using (var conn = await harness.OpenConnectionAsync())
        await using (var tx = await conn.BeginTransactionAsync())
        {
            // Overload 1: explicit DbTransactionContext
            var created = new OrderCreatedEvent(Guid.NewGuid(), "CUST-QS-1", 49.95m, DateTimeOffset.UtcNow);
            await outbox.StoreAsync(created, new DbTransactionContext(tx), CancellationToken.None);

            // Overload 2: fluent ToOutboxContext() extension
            var confirmed = new OrderConfirmedEvent(Guid.NewGuid(), DateTimeOffset.UtcNow);
            await outbox.StoreAsync(confirmed, tx.ToOutboxContext(), CancellationToken.None);

            await tx.CommitAsync();
        }

        int dispatched = await dispatcher.DispatchPendingAsync(repo, batchSize: 10, CancellationToken.None);
        if (dispatched != 2)
        {
            throw new InvalidOperationException($"Expected 2 dispatched messages, got {dispatched}.");
        }

        Console.WriteLine($"[Level 01] Stored and dispatched {dispatched} events end-to-end via SQLite in-memory.");
    }
}
