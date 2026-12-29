<!-- Copyright © Erickson Lopez. MIT License. -->

# Multi-Tenancy Architecture & Integration Guide

`EricksonLopez.Outbox` provides multi-tenancy primitives for multi-broker routing and multi-database architectures. These are **extension points** — contracts you implement and register via DI. The library does not auto-discover or register these implementations.

---

## 1. Core Abstractions

Multi-tenancy in `EricksonLopez.Outbox` is governed by two primary extension seams:

- **`ITenantBrokerRouter`** — Dynamically resolves the target topic/queue destination based on `tenantId`.
- **`UseRlsAwarePostgreSql` & `OutboxDispatchTenantContext` / `IOutboxDispatchContextAccessor`** — Enforces PostgreSQL Row-Level Security (RLS) session GUCs on database connections and propagates async-local tenant context through the dispatch pipeline (replacing the legacy `ITenantConnectionResolver` contract removed in `v4.0.0`).

Every outbox message carries an optional tenant identifier encoded as the `x-tenant-id` header. The `OutboxMessageBuilder.WithTenantId()` method sets this header on a per-message basis.

---

## 2. Setting Tenant Context on Enqueue

### Fluent Message Builder (`WithTenantId`)

```csharp
using EricksonLopez.Outbox;

// WithTenantId() adds the reserved header "x-tenant-id" to the message.
// The dispatcher forwards this header to the broker publisher, where
// ITenantBrokerRouter can use it to resolve the destination topic/queue.
await outbox.Publish(new OrderCreatedEvent(orderId))
    .WithTenantId("tenant-enterprise-01")
    .WithTransaction(tx.ToOutboxContext())
    .StoreAsync(cancellationToken);

// Equivalent explicit form using WithHeader():
await outbox.Publish(new OrderCreatedEvent(orderId))
    .WithHeader("x-tenant-id", "tenant-enterprise-01")
    .WithTransaction(tx.ToOutboxContext())
    .StoreAsync(cancellationToken);
```

---

## 3. `ITenantBrokerRouter` — Tenant-Aware Broker Routing

Implement this interface to route messages from different tenants to different topics, exchanges, or queue destinations:

```csharp
using EricksonLopez.Outbox.MultiTenancy;

public interface ITenantBrokerRouter
{
    // Resolves the message destination for a given tenant.
    // tenantId         — the value from the x-tenant-id header (may be null for non-tenant messages)
    // baseDestination  — the configured default destination
    // messageType      — the message type alias (e.g., "order.created.v1")
    // Returns          — the final routing destination (topic, queue, exchange name)
    string ResolveDestination(string? tenantId, string baseDestination, string messageType);
}
```

### Implementation Example

```csharp
using Microsoft.Extensions.DependencyInjection;

var services = new ServiceCollection();

// Registration:
services.AddSingleton<ITenantBrokerRouter, TenantPrefixBrokerRouter>();

public sealed class TenantPrefixBrokerRouter : ITenantBrokerRouter
{
    // Routes: "acme" + "order.created.v1" -> "acme.order.created.v1"
    public string ResolveDestination(string? tenantId, string baseDestination, string messageType)
        => tenantId is null ? baseDestination : $"{tenantId}.{messageType}";
}
```

### Compliance-Based Routing Example

```csharp
public sealed class ComplianceBrokerRouter : ITenantBrokerRouter
{
    public string ResolveDestination(string? tenantId, string baseDestination, string messageType)
        => tenantId switch
        {
            "tenant-eu-gdpr"  => $"kafka-europe.{messageType}",
            "tenant-us-hipaa" => $"azure-servicebus-us.{messageType}",
            _                 => baseDestination  // fall back to default destination
        };
}
```

---

## 4. `UseRlsAwarePostgreSql` & `OutboxDispatchTenantContext` — Row-Level Security & Dispatch Context

For PostgreSQL shared-schema multi-tenancy with Row-Level Security (RLS), `EricksonLopez.Outbox.Storage.PostgreSql` provides `UseRlsAwarePostgreSql`, and `EricksonLopez.Outbox` provides `OutboxDispatchTenantContext` + `IOutboxDispatchContextAccessor`:

```csharp
using System;
using EricksonLopez.Outbox.Dispatcher;
using EricksonLopez.Outbox.Storage.PostgreSql;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;

var builder = WebApplication.CreateBuilder(args);

// Enable RLS-aware PostgreSQL connections when configuring Outbox storage:
builder.Services.UseRlsAwarePostgreSql(options =>
{
    options.SessionSettingKey = "app.current_tenant_id";
});

// Inside a custom dispatcher middleware or broker publisher, push/inspect async-local tenant context:
using (OutboxDispatchTenantContext.Push("tenant-enterprise-01"))
{
    // Resolved downstream via IOutboxDispatchContextAccessor.CurrentTenantId
}
```

---

## 5. Multi-Tenant Inbox & Idempotency Isolation

`EricksonLopez.Inbox` and `EricksonLopez.Inbox.PostgreSql` extend tenant isolation to inbound message deduplication and HTTP endpoint idempotency:

- **Tenant-scoped deduplication**: When registering `AddInbox(...)`, `EricksonLopez.Inbox` composes deduplication keys with explicit consumer/tenant scope so one tenant's `MessageId` or HTTP `Idempotency-Key` never collides with or short-circuits another tenant's processing.
- **PostgreSQL RLS for Inbox tables**: `EricksonLopez.Inbox.PostgreSql` honors shared-schema Row-Level Security policies via the configured connection/session GUC when persisting and purging inbox records.
- **ASP.NET Core Endpoint Filter**: `EricksonLopez.Inbox.AspNetCore` evaluates `Idempotency-Key` requests within the active HTTP tenant context (`HttpContext`) before invoking the downstream handler.

---

## 6. Security & Isolation Invariants

1. **Header propagation**: `WithTenantId()` encodes the tenant identity into the `x-tenant-id` message header. This header is persisted in the outbox and forwarded to the broker publisher, enabling downstream consumers to enforce tenant isolation.

2. **Partition pruning**: The `IOutboxRepository.GetMessageAsync(id, createdAtHint, ct)` overload provides a PostgreSQL partition pruning hint for range-partitioned tables, enabling efficient per-tenant message lookups without full table scans.

3. **No automatic wiring**: If `ITenantBrokerRouter` is not registered in DI, the library uses its standard routing (default broker / `Route()` destination). RLS session GUC propagation and tenant routing are strictly opt-in.
