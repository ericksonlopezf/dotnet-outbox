<!-- Copyright © Erickson Lopez. MIT License. -->

# Getting Started — EricksonLopez.Outbox & EricksonLopez.Inbox

Complete developer guide to implementing the Transactional Outbox and Two-Phase Idempotent Inbox patterns with **EricksonLopez.Outbox** and **EricksonLopez.Inbox** on `.NET 10 LTS`.

---

## 1. The Dual-Write Hazard & Outbox Invariant

Updating a business entity in a relational database and publishing an event to a message broker over separate network calls creates the **dual-write anomaly**:
- If the database commit succeeds but the broker publish fails, downstream services permanently miss the event.
- If the broker publish succeeds before the database transaction commits and the transaction later rolls back, downstream services consume a phantom event.

The **Transactional Outbox Pattern** persists domain state and outbox messages inside the exact same ACID transaction, while the **Two-Phase Inbox Pattern** prevents duplicate and concurrent in-flight consumer side effects.

---

## 2. Installation

```bash
dotnet add package EricksonLopez.Outbox
dotnet add package EricksonLopez.Outbox.Storage.PostgreSql
dotnet add package EricksonLopez.Outbox.SourceGenerators
dotnet add package EricksonLopez.Outbox.Analyzers
```

For consumer deduplication:

```bash
dotnet add package EricksonLopez.Inbox
dotnet add package EricksonLopez.Inbox.PostgreSql
```

---

## 3. Define Message Contracts

```csharp
using System;
using System.Text.Json.Serialization;
using EricksonLopez.Outbox.Contracts;

namespace MyApp.Contracts;

[OutboxMessage("order.placed.v1")]
public sealed record OrderPlacedIntegrationEvent(Guid Id, Guid OrderId, decimal Amount);

[JsonSerializable(typeof(OrderPlacedIntegrationEvent))]
public partial class AppOutboxJsonContext : JsonSerializerContext;
```

---

## 4. Transactional Storage

```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Persistence;
using MyApp.Contracts;
using Npgsql;

public sealed class OrderFulfillmentService(NpgsqlDataSource dataSource, IOutbox outbox)
{
    public async Task CreateOrderAsync(Guid orderId, decimal amount, CancellationToken ct)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        await using var cmd = new NpgsqlCommand(
            "INSERT INTO orders (id, amount) VALUES (@id, @amount)",
            conn,
            tx);
        cmd.Parameters.AddWithValue("id", orderId);
        cmd.Parameters.AddWithValue("amount", amount);
        await cmd.ExecuteNonQueryAsync(ct);

        var integrationEvent = new OrderPlacedIntegrationEvent(Guid.NewGuid(), orderId, amount);
        await outbox.StoreAsync(integrationEvent, tx.ToOutboxContext(), ct);

        await tx.CommitAsync(ct);
    }
}
```

---

## 5. DI & Background Dispatcher Configuration

```csharp
using System;
using EricksonLopez.Outbox.Generated;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.Storage.PostgreSql;
using Microsoft.Extensions.DependencyInjection;
using MyApp.Contracts;

var services = new ServiceCollection();

services.AddOutbox(options =>
{
    options.UseGeneratedTypes(AppOutboxJsonContext.Default);
    options.UsePostgreSql("Host=localhost;Database=orders;Username=postgres");
});

services.AddOutboxDispatcher(options =>
{
    options.BatchSize = 100;
    options.PollingInterval = TimeSpan.FromMilliseconds(500);
    options.MaxRetryCount = 5;
});
```
