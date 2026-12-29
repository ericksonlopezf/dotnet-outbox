# EricksonLopez.Outbox.MediatR

Legacy transitional `MediatR` `INotificationPublisher` bridge for `EricksonLopez.Outbox` targeting `net10.0`. Because third-party `MediatR` relies on runtime reflection and dynamic type activation, this package is **not Native AOT or trim compatible** (`<IsAotCompatible>false</IsAotCompatible>`, `<IsTrimmable>false</IsTrimmable>`) and is deprecated in favor of `EricksonLopez.Outbox.Mediator` per [ADR-036](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/adr/036-legacy-mediatr-adapter-non-aot-deprecation.md).

> **Full Ecosystem Documentation:** [Repository README](https://github.com/ericksonlopezf/dotnet-outbox#readme) | [Official Docs](https://github.com/ericksonlopezf/dotnet-outbox/tree/main/docs) | [Web Portal](https://ericksonlopez.dev/outbox)

## Installation

```bash
dotnet add package EricksonLopez.Outbox.MediatR
```

> **Legacy Caveat ([ADR-036](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/adr/036-legacy-mediatr-adapter-non-aot-deprecation.md)):** For new services and all Native AOT (`PublishAot=true`) deployments, install [`EricksonLopez.Outbox.Mediator`](https://www.nuget.org/packages/EricksonLopez.Outbox.Mediator) paired with [`EricksonLopez.Mediator`](https://www.nuget.org/packages/EricksonLopez.Mediator) instead of `EricksonLopez.Outbox.MediatR`.

## Quick Start

```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Contracts;
using EricksonLopez.Outbox.MediatR;
using EricksonLopez.Outbox.Persistence;
using MediatR;
using Microsoft.Extensions.DependencyInjection;

namespace MyApp.Notifications;

[OutboxMessage("order.created.v1")]
public sealed record OrderCreatedNotification(Guid Id, Guid OrderId) : INotification;

public static class OutboxMediatRSetup
{
    public static void ConfigureServices(IServiceCollection services)
    {
        services.AddOutbox();
        services.AddMediatR(cfg => cfg.RegisterServicesFromAssemblyContaining<OrderCreatedNotification>());

        // Replaces MediatR's INotificationPublisher with OutboxNotificationPublisher (non-AOT)
        services.AddOutboxMediatRPublisher();
    }

    public static async Task PublishWithinTransactionAsync(
        IPublisher publisher,
        IOutboxTransactionContextAccessor txAccessor,
        IOutboxTransactionContext txContext,
        OrderCreatedNotification notification,
        CancellationToken ct)
    {
        using var scope = txAccessor.BeginScope(txContext);
        await publisher.Publish(notification, ct);
    }
}
```

## Key Types & Capabilities

| Type / Extension | Responsibility | Native AOT |
|---|---|:---:|
| `OutboxMediatRServiceCollectionExtensions` | Registers `IOutboxTransactionContextAccessor` and replaces `INotificationPublisher` with `OutboxNotificationPublisher` via `AddOutboxMediatRPublisher()`. | ❌ Non-AOT (`IsAotCompatible=false`) |
| `OutboxNotificationPublisher` | Persists `INotification` instances marked with `[OutboxMessage]` (or resolved via `IOutboxMessageTypeResolver`) into `IOutbox` within the active `IOutboxTransactionContext`, then invokes in-process MediatR handlers. | ❌ Non-AOT (`IsAotCompatible=false`) |
