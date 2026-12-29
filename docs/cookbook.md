<!-- Copyright © Erickson Lopez. MIT License. -->

# Transactional Outbox & Two-Phase Inbox Cookbook

Production-grade recipes and architectural patterns for `EricksonLopez.Outbox` and `EricksonLopez.Inbox` (v4.0.0, `.NET 10 LTS`). Every recipe strictly uses verified public contracts from the [API Inventory](showcase/api-inventory.md).

---

## Recipes Index

1. [Recipe 1: Atomic Transaction with Raw ADO.NET (PostgreSQL)](#recipe-1-atomic-transaction-with-raw-adonet-postgresql)
2. [Recipe 2: Atomic Transaction with Entity Framework Core](#recipe-2-atomic-transaction-with-entity-framework-core)
3. [Recipe 3: High-Throughput Zero-Allocation Batching](#recipe-3-high-throughput-zero-allocation-batching)
4. [Recipe 4: Clean Architecture & Domain Events via Interceptor](#recipe-4-clean-architecture--domain-events-via-interceptor)
5. [Recipe 5: Scheduled & Delayed Message Delivery](#recipe-5-scheduled--delayed-message-delivery)
6. [Recipe 6: Two-Phase Idempotent Consumer & Inbox Deduplication](#recipe-6-two-phase-idempotent-consumer--inbox-deduplication)
7. [Recipe 7: ASP.NET Core HTTP `Idempotency-Key` Endpoint Filter](#recipe-7-aspnet-core-http-idempotency-key-endpoint-filter)
8. [Recipe 8: Custom Dispatch Middleware (Telemetry & Enrichment)](#recipe-8-custom-dispatch-middleware-telemetry--enrichment)
9. [Recipe 9: Serverless & Cron On-Demand Dispatching (`ManualOutboxDispatcher`)](#recipe-9-serverless--cron-on-demand-dispatching-manualoutboxdispatcher)
10. [Recipe 10: Unit Testing Without a Database (`InMemoryOutboxStore`)](#recipe-10-unit-testing-without-a-database-inmemoryoutboxstore)
11. [Recipe 11: Exception-Aware Custom `IRetryPolicy`](#recipe-11-exception-aware-custom-iretrypolicy)
12. [Recipe 12: Dead Letter Queue Administration (Purge + Crash Recovery)](#recipe-12-dead-letter-queue-administration-purge--crash-recovery)
13. [Recipe 13: Implementing a Custom `IBrokerPublisher` with Correct `DispatchResult` Mapping](#recipe-13-implementing-a-custom-ibrokerpublisher-with-correct-dispatchresult-mapping)

---

## Recipe 1: Atomic Transaction with Raw ADO.NET (PostgreSQL)

### Problem
You need to insert a business entity using raw SQL (`Npgsql`) and guarantee that an integration event is saved in the outbox within the exact same database transaction.

### Solution
Wrap the active `NpgsqlTransaction` using `tx.ToOutboxContext()` from `EricksonLopez.Outbox.Persistence` and call `IOutbox.StoreAsync`.

### Complete Code
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Contracts;
using EricksonLopez.Outbox.Persistence;
using Npgsql;

namespace Cookbook.Orders;

[OutboxMessage("order.created.v1")]
public sealed record OrderCreatedEvent(Guid Id, string CustomerId, decimal Amount, DateTimeOffset CreatedAt);

public sealed class OrderRepository
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly IOutbox _outbox;

    public OrderRepository(NpgsqlDataSource dataSource, IOutbox outbox)
    {
        _dataSource = dataSource;
        _outbox = outbox;
    }

    public async Task CreateOrderAsync(Guid orderId, string customerId, decimal amount, CancellationToken ct)
    {
        await using var conn = await _dataSource.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        await using var cmd = new NpgsqlCommand(
            "INSERT INTO orders (id, customer_id, total, created_at) VALUES (@id, @cid, @tot, @cat)",
            conn,
            tx);
        cmd.Parameters.AddWithValue("id", orderId);
        cmd.Parameters.AddWithValue("cid", customerId);
        cmd.Parameters.AddWithValue("tot", amount);
        cmd.Parameters.AddWithValue("cat", DateTimeOffset.UtcNow);
        await cmd.ExecuteNonQueryAsync(ct);

        var @event = new OrderCreatedEvent(orderId, customerId, amount, DateTimeOffset.UtcNow);
        await _outbox.StoreAsync(@event, tx.ToOutboxContext(), ct);

        await tx.CommitAsync(ct);
    }
}
```

### Explanation
1. `conn.BeginTransactionAsync(ct)` opens a single PostgreSQL ACID transaction.
2. Both the domain `INSERT` and `_outbox.StoreAsync(@event, tx.ToOutboxContext(), ct)` enlist on that same `NpgsqlTransaction`.
3. `tx.CommitAsync(ct)` commits domain state and outbox payload atomically. If any failure occurs prior to commit, both roll back together.

### Best Practices
- Always include a `public Guid Id` property on `[OutboxMessage]` contracts to satisfy `OUTBOX001`.
- Use `tx.ToOutboxContext()` instead of opening a secondary connection for outbox writes.

### Common Pitfalls
- Calling `tx.CommitAsync(ct)` before `_outbox.StoreAsync(...)`, which re-introduces the dual-write hazard.
- Passing `null` as the transaction context, which triggers analyzer `OUTBOX007` and breaks atomicity.

---

## Recipe 2: Atomic Transaction with Entity Framework Core

### Problem
You use Entity Framework Core for aggregate persistence and must enlist `IOutbox` writes inside the EF Core `IDbContextTransaction`.

### Solution
Start a transaction via `dbContext.Database.BeginTransactionAsync(ct)`, extract its `DbTransaction` with `DbTransactionContext`, call `IOutbox.StoreAsync`, and commit.

### Complete Code
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Contracts;
using EricksonLopez.Outbox.Persistence;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;

namespace Cookbook.EfCore;

[OutboxMessage("order.created.v1")]
public sealed record OrderCreatedEvent(Guid Id, string CustomerId, decimal Total, DateTimeOffset CreatedAt);

public sealed class Order
{
    public Guid Id { get; set; }
    public string CustomerId { get; set; } = string.Empty;
    public decimal Total { get; set; }
}

public sealed class AppDbContext(DbContextOptions<AppDbContext> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();
}

public sealed class OrderCommandHandler(AppDbContext dbContext, IOutbox outbox)
{
    public async Task HandleCreateOrderAsync(string customerId, decimal total, CancellationToken ct)
    {
        await using var transaction = await dbContext.Database.BeginTransactionAsync(ct);

        var order = new Order { Id = Guid.NewGuid(), CustomerId = customerId, Total = total };
        dbContext.Orders.Add(order);
        await dbContext.SaveChangesAsync(ct);

        var dbTransaction = transaction.GetDbTransaction();
        var @event = new OrderCreatedEvent(order.Id, customerId, total, DateTimeOffset.UtcNow);
        await outbox.StoreAsync(@event, new DbTransactionContext(dbTransaction), ct);

        await transaction.CommitAsync(ct);
    }
}
```

### Explanation
1. `BeginTransactionAsync` opens a database transaction shared by EF Core's change tracker and ADO.NET.
2. `SaveChangesAsync` flushes domain entities without committing yet.
3. `new DbTransactionContext(transaction.GetDbTransaction())` bridges EF Core's `IDbContextTransaction` into `IOutbox`.
4. `transaction.CommitAsync` makes both tables durable simultaneously.

### Best Practices
- Call `modelBuilder.ApplyOutboxEntityConfigurations()` in `OnModelCreating` if using `EricksonLopez.Outbox.EntityFrameworkCore`.
- Keep `SaveChangesAsync` and `StoreAsync` inside the same `BeginTransactionAsync` scope.

### Common Pitfalls
- Calling `SaveChangesAsync` without an explicit `BeginTransactionAsync` and then writing to `IOutbox` outside the commit boundary.

---

## Recipe 3: High-Throughput Zero-Allocation Batching

### Problem
You ingest high-volume event bursts and need to insert hundreds of outbox rows in a single round-trip without intermediate `ToArray()` heap allocations.

### Solution
Pass a contiguous `ReadOnlyMemory<TMessage>` slice directly to `IOutbox.StoreAsync(ReadOnlyMemory<TMessage>, IOutboxTransactionContext, CancellationToken)`.

### Complete Code
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Contracts;
using EricksonLopez.Outbox.Persistence;
using Npgsql;

namespace Cookbook.Batching;

[OutboxMessage("sensor.reading.v1")]
public sealed record SensorReading(Guid Id, string SensorId, double Celsius);

public sealed class TelemetryIngestor(NpgsqlDataSource dataSource, IOutbox outbox)
{
    public async Task IngestSensorReadingsAsync(SensorReading[] readings, int count, CancellationToken ct)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        var slice = new ReadOnlyMemory<SensorReading>(readings, 0, count);
        await outbox.StoreAsync(slice, tx.ToOutboxContext(), ct);

        await tx.CommitAsync(ct);
    }
}
```

### Explanation
1. `ReadOnlyMemory<SensorReading>` avoids LINQ `.ToArray()` materialization overhead.
2. `DefaultOutbox` serializes each element into a `[ThreadStatic]` pooled buffer and invokes `IOutboxRepository.InsertBatchAsync`.
3. On PostgreSQL, `PostgreSqlOutboxRepository` executes a single `UNNEST` batch insert.

### Best Practices
- Prefer `ReadOnlyMemory<T>` over `IEnumerable<T>` on high-throughput ingestion hot paths.
- Rent backing arrays from `ArrayPool<T>.Shared` when batch sizes vary dynamically.

### Common Pitfalls
- Calling `outbox.StoreAsync(enumerable, tx, ct)` without qualifying `OutboxExtensions.StoreAsync`, which resolves to `IOutbox.StoreAsync<IEnumerable<T>>` instead of the batch extension.

---

## Recipe 4: Clean Architecture & Domain Events via Interceptor

### Problem
Your DDD aggregates accumulate domain events in memory and you want EF Core `SaveChangesAsync` to persist them to the outbox automatically in the same transaction.

### Solution
Implement an EF Core `SaveChangesInterceptor` that extracts domain events before save, enlists in `CurrentTransaction` (or opens a scoped transaction), and commits in `SavedChangesAsync`.

### Complete Code
```csharp
using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Persistence;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Storage;

namespace Cookbook.DomainEvents;

public interface IHasDomainEvents
{
    IReadOnlyCollection<object> DomainEvents { get; }
    void ClearDomainEvents();
}

public sealed class OutboxDomainEventsInterceptor(IOutbox outbox) : SaveChangesInterceptor
{
    private readonly ConditionalWeakTable<DbContext, IDbContextTransaction> _ownedTransactions = new();

    public override async ValueTask<InterceptionResult<int>> SavingChangesAsync(
        DbContextEventData eventData,
        InterceptionResult<int> result,
        CancellationToken cancellationToken = default)
    {
        var dbContext = eventData.Context;
        if (dbContext is null) return await base.SavingChangesAsync(eventData, result, cancellationToken);

        var entities = dbContext.ChangeTracker.Entries<IHasDomainEvents>()
            .Select(static e => e.Entity)
            .Where(static e => e.DomainEvents.Count > 0)
            .ToList();

        if (entities.Count == 0) return await base.SavingChangesAsync(eventData, result, cancellationToken);

        var events = entities.SelectMany(static e => e.DomainEvents).ToList();
        entities.ForEach(static e => e.ClearDomainEvents());

        var tx = dbContext.Database.CurrentTransaction;
        if (tx is null)
        {
            tx = await dbContext.Database.BeginTransactionAsync(cancellationToken);
            _ownedTransactions.AddOrUpdate(dbContext, tx);
        }

        var txCtx = tx.GetDbTransaction().ToOutboxContext();
        foreach (var domainEvent in events)
        {
            await outbox.StoreAsync(domainEvent, txCtx, cancellationToken);
        }

        return await base.SavingChangesAsync(eventData, result, cancellationToken);
    }

    public override async ValueTask<int> SavedChangesAsync(
        SaveChangesCompletedEventData eventData,
        int result,
        CancellationToken cancellationToken = default)
    {
        if (eventData.Context is { } dbContext && _ownedTransactions.TryGetValue(dbContext, out var ownedTx))
        {
            _ownedTransactions.Remove(dbContext);
            await using (ownedTx)
            {
                await ownedTx.CommitAsync(cancellationToken);
            }
        }

        return await base.SavedChangesAsync(eventData, result, cancellationToken);
    }
}
```

### Explanation
1. `SavingChangesAsync` drains domain events and ensures an active `IDbContextTransaction` exists before `SaveChanges` writes entities.
2. All events are written via `outbox.StoreAsync` on the same underlying `DbTransaction`.
3. `SavedChangesAsync` commits owned transactions only after EF Core confirms database persistence succeeded.

### Best Practices
- Clean up owned transactions in `SaveChangesFailedAsync` as well to prevent leaked connections on concurrency exceptions.
- Register the interceptor as `Scoped` alongside your `DbContext`.

### Common Pitfalls
- Storing outbox rows without starting a transaction when `CurrentTransaction` is null, which leaves outbox records un-rolled-back if `SaveChanges` fails.

---

## Recipe 5: Scheduled & Delayed Message Delivery

### Problem
You need an event to remain stored atomically now, but stay invisible to the background dispatcher until a scheduled future UTC timestamp or delay expires.

### Solution
Use `OutboxMessageBuilder<TMessage>.WithDelay(TimeSpan)` or `.WithDeliverAt(DateTimeOffset)` inside a fluent `outbox.Publish(message)` chain.

### Complete Code
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Contracts;
using EricksonLopez.Outbox.Persistence;

namespace Cookbook.Scheduling;

[OutboxMessage("invoice.reminder_due.v1")]
public sealed record InvoicePaymentReminderDue(Guid Id, Guid InvoiceId, DateTimeOffset OccurredAt);

public sealed class PaymentReminderService(IOutbox outbox)
{
    public async Task SchedulePaymentReminderAsync(
        Guid invoiceId,
        IOutboxTransactionContext transaction,
        CancellationToken ct)
    {
        var reminderEvent = new InvoicePaymentReminderDue(Guid.NewGuid(), invoiceId, DateTimeOffset.UtcNow);

        await outbox.Publish(reminderEvent)
            .WithTransaction(transaction)
            .WithCorrelationId($"invoice-{invoiceId:N}")
            .WithDelay(TimeSpan.FromHours(24))
            .StoreAsync(ct);
    }
}
```

### Explanation
1. `outbox.Publish(reminderEvent)` returns a single-use `OutboxMessageBuilder<T>`.
2. `.WithDelay(TimeSpan.FromHours(24))` computes `DeliverAt = UtcNow + delay`.
3. `.StoreAsync(ct)` persists the row with `deliver_at` set and automatically disposes the builder (`BC-023`).

### Best Practices
- Ensure `OutboxRuntimeOptions.MaxMessageAge` is strictly greater than your maximum scheduling horizon (default is 30 days).
- Use `.WithDeliverAt(utcTimestamp)` when scheduling at an explicit UTC calendar instant.

### Common Pitfalls
- Reusing an `OutboxMessageBuilder<T>` after `StoreAsync()`, which throws `ObjectDisposedException` (`BC-023`).
- Forgetting `.WithTransaction(...)`, which triggers analyzer `OUTBOX010`.

---

## Recipe 6: Two-Phase Idempotent Consumer & Inbox Deduplication

### Problem
Under At-Least-Once broker delivery, duplicate or concurrent message deliveries can arrive at your consumer. You must prevent duplicate side effects and guard against concurrent in-flight races.

### Solution
Use `EricksonLopez.Inbox.IIdempotencyChecker` (or `IInboxStore` directly) backed by a storage package such as `EricksonLopez.Inbox.PostgreSql` or `EricksonLopez.Inbox.Sqlite`.

### Complete Code
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox;
using EricksonLopez.Inbox.Persistence;
using Npgsql;

namespace Cookbook.Inbox;

[InboxConsumer("payment.processed.v1", maxAgeMinutes: 10080)]
public sealed class PaymentProcessedConsumer(
    NpgsqlDataSource dataSource,
    IIdempotencyChecker idempotencyChecker)
{
    public async Task ConsumeAsync(string messageId, Guid orderId, CancellationToken ct)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        var inboxTx = tx.ToInboxContext();

        bool executed = await idempotencyChecker.ExecuteIdempotentlyAsync(
            messageId: messageId,
            consumerName: "BillingService.PaymentConsumer",
            handler: async token =>
            {
                await using var cmd = new NpgsqlCommand(
                    "UPDATE orders SET status = 'Paid' WHERE id = @id",
                    conn,
                    tx);
                cmd.Parameters.AddWithValue("id", orderId);
                await cmd.ExecuteNonQueryAsync(token);
            },
            transaction: inboxTx,
            cancellationToken: ct);

        if (!executed)
        {
            await tx.RollbackAsync(ct);
            return;
        }

        await tx.CommitAsync(ct);
    }
}
```

### Explanation
1. `ExecuteIdempotentlyAsync` invokes `IInboxStore.TryClaimAsync` to insert an `InProgress` row with a `locked_until` lease.
2. If another replica already holds an active lease, `InboxMessageInProgressException` is thrown so the broker NACKs and retries rather than ACKing prematurely.
3. Once the handler completes, `CompleteAsync` transitions the entry to `InboxEntryStatus.Completed`; if the handler throws, `ReleaseAsync` frees the claim immediately.

### Best Practices
- Always use a stable, unique `consumerName` per logical consumer handler.
- Handle `InboxMessageInProgressException` in your broker adapter by NACKing/requeuing rather than swallowing it.

### Common Pitfalls
- Sharing a single `consumerName` across two distinct downstream handlers, causing the second handler to skip messages processed by the first.

---

## Recipe 7: ASP.NET Core HTTP `Idempotency-Key` Endpoint Filter

### Problem
An API client retries a `POST /api/checkout` request after a network timeout. The API must guard against concurrent in-flight duplicates (`409 Conflict`) and skip already-completed replays.

### Solution
Register `AddInbox()` plus a concrete `IInboxStore` (such as `AddPostgreSqlInbox()` or `AddSqliteInbox()`) and attach `.RequireIdempotency()` from `EricksonLopez.Inbox.AspNetCore`.

### Complete Code
```csharp
using System;
using EricksonLopez.Inbox;
using EricksonLopez.Inbox.AspNetCore;
using EricksonLopez.Inbox.Sqlite;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;

namespace Cookbook.AspNetCore;

public static class CheckoutHost
{
    public static WebApplication BuildApp(string[] args, string sqliteConnectionString)
    {
        var builder = WebApplication.CreateBuilder(args);

        builder.Services.AddInbox(options =>
        {
            options.ClaimLeaseDuration = TimeSpan.FromMinutes(2);
            options.RetentionPeriod = TimeSpan.FromDays(7);
        });
        builder.Services.AddSqliteInbox(sqliteConnectionString);

        var app = builder.Build();

        app.MapPost("/api/checkout", () =>
            Results.Ok(new { status = "Confirmed", orderId = Guid.NewGuid() }))
            .RequireIdempotency();

        return app;
    }
}
```

### Explanation
1. `RequireIdempotency()` attaches `IdempotentEndpointFilter` to the endpoint or route group.
2. Incoming requests carrying an `Idempotency-Key` header execute two-phase `TryClaimAsync` -> endpoint handler -> `CompleteAsync` (or `ReleaseAsync` on unhandled exception).
3. Duplicate concurrent in-flight requests return HTTP `409 Conflict`; already-completed replays short-circuit with the `X-Idempotency-Replayed` indicator.

### Best Practices
- Configure `ClaimLeaseDuration` slightly above your maximum HTTP request timeout.
- Apply `.RequireIdempotency()` on route groups (`MapGroup("/api/orders").RequireIdempotency()`) for consistent API enforcement.

### Common Pitfalls
- Sending keys longer than `IdempotentEndpointFilter.MaxIdempotencyKeyLength` (256 chars), which are rejected by the filter.

---

## Recipe 8: Custom Dispatch Middleware (Telemetry & Enrichment)

### Problem
You need to observe dispatch latency, filter messages, or inspect metadata in a composable pipeline before messages reach `IBrokerPublisher`.

### Solution
Implement `IOutboxMiddleware` and register it as a singleton/scoped service in DI before calling `AddOutboxDispatcher`.

### Complete Code
```csharp
using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.Pipeline;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Cookbook.Middleware;

public sealed class TimingOutboxMiddleware(ILogger<TimingOutboxMiddleware> logger) : IOutboxMiddleware
{
    public async ValueTask<DispatchResult> InvokeAsync(
        OutboxMessage message,
        OutboxMessageMetadata metadata,
        OutboxPipelineDelegate next,
        CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();
        var result = await next(message, metadata, cancellationToken);
        var elapsed = Stopwatch.GetElapsedTime(started);

        logger.LogInformation(
            "Dispatched {MessageType} ({MessageId}) success={Success} in {ElapsedMs}ms",
            message.MessageType,
            message.Id,
            result.Success,
            elapsed.TotalMilliseconds);

        return result;
    }
}

public static class MiddlewareRegistration
{
    public static void Configure(IServiceCollection services)
    {
        services.AddSingleton<IOutboxMiddleware, TimingOutboxMiddleware>();
        services.AddOutboxDispatcher(options => options.HasOnlySingletonMiddlewares = true);
    }
}
```

### Explanation
1. `OutboxPipeline` chains registered `IOutboxMiddleware` instances in registration order around the terminal `IBrokerPublisher`.
2. Setting `HasOnlySingletonMiddlewares = true` caches the compiled pipeline delegate across batches, eliminating per-message allocations.

### Best Practices
- Make middlewares stateless and `Singleton` whenever possible so `HasOnlySingletonMiddlewares = true` can cache the pipeline.
- Always propagate `cancellationToken` into `next(...)`.

### Common Pitfalls
- Marking `HasOnlySingletonMiddlewares = true` when a registered `IOutboxMiddleware` depends on a `Scoped` `DbContext`.

---

## Recipe 9: Serverless & Cron On-Demand Dispatching (`ManualOutboxDispatcher`)

### Problem
You run in a serverless function or scheduled job where a 24/7 `BackgroundService` dispatcher is inappropriate and you want deterministic on-demand draining.

### Solution
Register `ManualOutboxDispatcher` in DI and invoke `DispatchPendingAsync(IOutboxRepository, int batchSize, CancellationToken)`.

### Complete Code
```csharp
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.Persistence;

namespace Cookbook.Serverless;

public sealed class OutboxDrainJob(
    ManualOutboxDispatcher dispatcher,
    IOutboxRepository repository)
{
    public async Task<int> RunAsync(CancellationToken ct)
    {
        int totalDispatched = 0;
        int batchDispatched;

        do
        {
            batchDispatched = await dispatcher.DispatchPendingAsync(repository, batchSize: 100, ct);
            totalDispatched += batchDispatched;
        }
        while (batchDispatched == 100 && !ct.IsCancellationRequested);

        return totalDispatched;
    }
}
```

### Explanation
1. `ManualOutboxDispatcher` is intentionally not registered by `AddOutbox()` — add `services.AddScoped<ManualOutboxDispatcher>()` in DI.
2. `DispatchPendingAsync` fetches up to `batchSize` pending messages, publishes each via `IBrokerPublisher`, and marks dispatched rows atomically.

### Best Practices
- Loop in bounded batches until `batchDispatched < batchSize` or a per-invocation time budget is reached.
- Keep `AddOutboxDispatcher()` omitted in serverless functions so no background polling loops start.

### Common Pitfalls
- Calling `DispatchPendingAsync` without registering `ManualOutboxDispatcher` and `IOutboxRepository` in the DI container.

---

## Recipe 10: Unit Testing Without a Database (`InMemoryOutboxStore`)

### Problem
You want fast, deterministic unit tests verifying that command handlers emit expected integration events without containers or mocks.

### Solution
Use `InMemoryOutboxStore`, `OutboxTesterImpl`, and `TestingOutboxExtensions` from `EricksonLopez.Outbox.Testing`.

### Complete Code
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Contracts;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Testing;

namespace Cookbook.Testing;

[OutboxMessage("order.created.v1")]
public sealed record OrderCreatedEvent(Guid Id, string CustomerId, decimal Total);

public sealed class OrderHandler(IOutbox outbox)
{
    public ValueTask CreateOrderAsync(Guid orderId, string customerId, decimal total, IOutboxTransactionContext tx, CancellationToken ct) =>
        outbox.StoreAsync(new OrderCreatedEvent(orderId, customerId, total), tx, ct);
}

public static class OrderHandlerVerification
{
    public static async Task VerifyAsync(CancellationToken ct)
    {
        var store = new InMemoryOutboxStore();
        var handler = new OrderHandler(store);
        var fakeTx = new OutboxTransactionContext(new object(), new object());

        await handler.CreateOrderAsync(Guid.NewGuid(), "customer-123", 99.95m, fakeTx, ct);

        var published = store.ShouldHavePublishedOnce<OrderCreatedEvent>(e => e.CustomerId == "customer-123");
        if (published.Total != 99.95m)
        {
            throw new InvalidOperationException("Unexpected order total.");
        }

        IOutboxTester tester = new OutboxTesterImpl(store);
        tester.ShouldHavePublished<OrderCreatedEvent>().Once();
        store.Reset();
    }
}
```

### Explanation
1. `InMemoryOutboxStore` implements `IOutbox` in memory and captures every message stored via `StoreAsync` or `Publish`.
2. `TestingOutboxExtensions` provides `ShouldHavePublishedOnce<T>`, `ShouldHavePublishedTimes<T>`, `ShouldNotHavePublished<T>`, and `TotalPublishedCount()`.
3. `OutboxTesterImpl` adds fluent `.WithCondition(...)` assertions via `IOutboxTester`.

### Best Practices
- Pair `FakeOutboxRepository`, `FakeBrokerPublisher`, and `FakeOutboxDispatcher` for end-to-end dispatcher unit tests without Docker.
- Call `store.Reset()` between test cases if reusing a fixture instance.

### Common Pitfalls
- Passing `null!` instead of `new OutboxTransactionContext(new object(), new object())`, which triggers analyzer `OUTBOX007`.

---

## Recipe 11: Exception-Aware Custom `IRetryPolicy`

### Problem
You need retry delays to inspect exception types so transient network timeouts retry while permanent schema or validation exceptions fail fast.

### Solution
Implement `IRetryPolicy` from `EricksonLopez.Outbox.Retry` with explicit `ShouldRetry(int, Exception)` and `GetNextDelay(int)` logic.

### Complete Code
```csharp
using System;
using System.Net.Sockets;
using EricksonLopez.Outbox.Retry;

namespace Cookbook.Retry;

public sealed class ExceptionAwareRetryPolicy(int maxAttempts = 5) : IRetryPolicy
{
    public bool ShouldRetry(int currentAttempt, Exception exception)
    {
        if (currentAttempt >= maxAttempts)
        {
            return false;
        }

        return exception is TimeoutException or SocketException;
    }

    public TimeSpan GetNextDelay(int currentAttempt) => currentAttempt switch
    {
        1 => TimeSpan.FromSeconds(1),
        2 => TimeSpan.FromSeconds(5),
        3 => TimeSpan.FromSeconds(15),
        _ => TimeSpan.FromSeconds(30)
    };
}
```

### Explanation
1. `ShouldRetry` inspects both the attempt count and exception hierarchy before scheduling a retry wait.
2. `GetNextDelay` computes bounded delay intervals for recoverable attempts.
3. For standard broker wrapping via `OutboxOptions.UseBroker(...)`, pair `RetryPolicy` subclasses (`FixedDelayRetryPolicy`, `ExponentialBackoffRetryPolicy`, `JitterRetryPolicy`) with `CircuitBreakerState`.

### Best Practices
- Whitelist known transient exception types rather than retrying arbitrary exceptions unconditionally.
- Cap maximum attempt counts (`3`–`10`) to avoid blocking worker concurrency.

### Common Pitfalls
- Retrying `ArgumentException` or serialization exceptions, which can never succeed on redelivery and delay dead-letter quarantine.

---

## Recipe 12: Dead Letter Queue Administration (Purge + Crash Recovery)

### Problem
You need administrative maintenance routines to purge aged dead-letter entries and manually reclaim stuck `InFlight` rows after an unexpected worker crash.

### Solution
Use `IDeadLetterRepository.PurgeAsync` and `IOutboxRepository.ReclaimStaleMessagesAsync` from `EricksonLopez.Outbox.Persistence`.

### Complete Code
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Persistence;

namespace Cookbook.Administration;

public static class OutboxMaintenanceOperations
{
    public static Task PurgeOldDeadLettersAsync(
        IDeadLetterRepository dlqRepository,
        int retentionDays = 30,
        CancellationToken ct = default)
    {
        var cutoff = DateTimeOffset.UtcNow.AddDays(-retentionDays);
        return dlqRepository.PurgeAsync(cutoff, ct);
    }

    public static ValueTask<int> ReclaimStuckMessagesAsync(
        IOutboxRepository outboxRepository,
        TimeSpan? staleTimeout = null,
        CancellationToken ct = default)
    {
        var timeout = staleTimeout ?? TimeSpan.FromMinutes(5);
        return outboxRepository.ReclaimStaleMessagesAsync(timeout, ct);
    }
}
```

### Explanation
1. `PurgeAsync(cutoff, ct)` deletes quarantined DLQ rows older than the retention horizon.
2. `ReclaimStaleMessagesAsync(timeout, ct)` resets expired `InFlight` leases back to `Pending` (or `DeadLettered` if `retry_count + 1 >= MaxRetryCount` per `BC-025`).

### Best Practices
- Keep `staleTimeout` strictly larger than your worst-case single-batch publish duration plus lease renewal interval.
- Monitor non-zero return counts from `ReclaimStaleMessagesAsync` as an early indicator of worker OOM kills or network stalls.

### Common Pitfalls
- Passing `DateTimeOffset.MaxValue` to `PurgeAsync`, which deletes active uninspected dead-letter diagnostics.

---

## Recipe 13: Implementing a Custom `IBrokerPublisher` with Correct `DispatchResult` Mapping

### Problem
You are building a custom `IBrokerPublisher` adapter for an internal transport and must map transport outcomes safely without crashing the dispatcher worker.

### Solution
Implement `IBrokerPublisher.PublishRawAsync` and `BrokerSystemName`, returning explicit `DispatchResult` factory states (`Ok`, `FailAndRetry`, `FailFatal`).

### Complete Code
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Retry;

namespace Cookbook.CustomBroker;

public interface IInternalBusClient
{
    Task SendAsync(string destination, ReadOnlyMemory<byte> payload, CancellationToken ct);
}

public sealed class InternalBusPublisher(IInternalBusClient client) : IBrokerPublisher
{
    private readonly CircuitBreakerState _circuitBreaker = new(failureThreshold: 5, openDuration: TimeSpan.FromSeconds(30));

    public string BrokerSystemName => "internal-bus";

    public async ValueTask<DispatchResult> PublishRawAsync(
        OutboxMessage message,
        OutboxMessageMetadata metadata,
        DispatchContext context)
    {
        if (!_circuitBreaker.AllowRequest())
        {
            return DispatchResult.FailAndRetry(
                new CircuitBreakerOpenException("Internal bus circuit breaker is open."),
                incrementRetryCount: false);
        }

        try
        {
            var destination = context.ResolveDestination(message.TenantId, message.MessageType, message.MessageType);
            await client.SendAsync(destination, message.Payload, context.CancellationToken);
            _circuitBreaker.RecordSuccess();
            return DispatchResult.Ok();
        }
        catch (TimeoutException ex)
        {
            _circuitBreaker.RecordFailure();
            return DispatchResult.FailAndRetry(ex);
        }
        catch (ArgumentException ex)
        {
            return DispatchResult.FailFatal(ex);
        }
    }
}
```

### Explanation
1. `BrokerSystemName` populates the OpenTelemetry `messaging.system` attribute automatically.
2. `context.ResolveDestination(...)` applies any registered `ITenantBrokerRouter` before sending.
3. Transient failures return `DispatchResult.FailAndRetry`, circuit-open throttling uses `incrementRetryCount: false`, and permanent schema errors return `DispatchResult.FailFatal`.

### Best Practices
- Never return `default(DispatchResult)` (enforced at compile time by analyzer `OUTBOX012`).
- Call `result.ThrowIfInvalid()` in unit tests to assert valid state combinations.

### Common Pitfalls
- Allowing unhandled exceptions to escape `PublishRawAsync` instead of mapping them to `DispatchResult`.
