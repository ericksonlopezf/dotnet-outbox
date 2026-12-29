<!-- Copyright © Erickson Lopez. MIT License. -->

# Quick Start — `EricksonLopez.Outbox`

## 1. Installation

```bash
dotnet add package EricksonLopez.Outbox
dotnet add package EricksonLopez.Outbox.EntityFrameworkCore
dotnet add package EricksonLopez.Outbox.SourceGenerators
```

## 2. Register Outbox Services

```csharp
using System;
using System.Text.Json.Serialization;
using EricksonLopez.Outbox.Contracts;
using EricksonLopez.Outbox.EntityFrameworkCore;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.Serialization;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

[OutboxMessage("order.created.v1")]
public sealed record OrderCreatedEvent(Guid Id, Guid OrderId);

[JsonSerializable(typeof(OrderCreatedEvent))]
public partial class QuickStartJsonContext : JsonSerializerContext;

public static class QuickStartRegistration
{
    public static void Configure(IServiceCollection services)
    {
        services.AddOutbox(options =>
        {
            options.UseSerializer(new NativeAotJsonSerializer(QuickStartJsonContext.Default));
        });
        services.AddOutboxEntityFrameworkCore<DbContext>();
        services.AddOutboxDispatcher(options =>
        {
            options.BatchSize = 100;
            options.PollingInterval = TimeSpan.FromMilliseconds(500);
        });
    }
}
```

## 3. Store Messages Within a Business Transaction

```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Persistence;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;

public sealed class CreateOrderHandler(IOutbox outbox, DbContext dbContext)
{
    public async Task HandleAsync(OrderCreatedEvent evt, CancellationToken ct)
    {
        await using var tx = await dbContext.Database.BeginTransactionAsync(ct);
        await dbContext.SaveChangesAsync(ct);
        await outbox.StoreAsync(evt, tx.GetDbTransaction().ToOutboxContext(), ct);
        await tx.CommitAsync(ct);
    }
}
```
