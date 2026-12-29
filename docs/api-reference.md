<!-- Copyright © Erickson Lopez. MIT License. -->

# Public API Reference Guide (Microsoft Learn Format)

Authoritative technical reference for the core public contracts across `EricksonLopez.Outbox` and `EricksonLopez.Inbox` (v4.0.0, `.NET 10 LTS`). For the complete 1,366-entry symbol table across all 44 `src/` packages, see [`docs/showcase/api-inventory.md`](showcase/api-inventory.md).

---

## `EricksonLopez.Outbox.IOutbox.StoreAsync<TMessage>(TMessage, IOutboxTransactionContext, CancellationToken)`

### 1. Signature
```csharp
ValueTask StoreAsync<TMessage>(
    TMessage message,
    IOutboxTransactionContext transaction,
    CancellationToken cancellationToken = default) where TMessage : notnull;
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `message` | `TMessage` | Domain or integration event to serialize and store atomically. | Must be non-null (`TMessage : notnull`), registered via `[OutboxMessage("alias")]` or `AddOutbox`, and within `MaxPayloadSizeInBytes`. | Required |
| `transaction` | `IOutboxTransactionContext` | Active local database transaction (`DbTransactionContext` or `MongoDbTransactionContext`). | Must be non-null and backed by an open transaction matching the configured store. | Required |
| `cancellationToken` | `CancellationToken` | Cooperative cancellation token propagated to `IOutboxRepository.InsertAsync`. | Checked prior to and during database I/O. | `default` |

### 3. Returns
`ValueTask` representing the asynchronous outbox persistence operation.

### 4. Exceptions & Failure Contracts
- `ArgumentNullException`: Thrown when `message` or `transaction` is `null`.
- `OutboxTypeNotRegisteredException`: Thrown when `ThrowOnUnregisteredType` is `true` and `TMessage` is missing from `IOutboxMessageTypeResolver`.
- `OutboxPayloadTooLargeException` / `OutboxHeadersTooLargeException`: Thrown when serialized size exceeds `MaxPayloadSizeInBytes` / `MaxHeaderSizeInBytes`.

### 5. Remarks
Executes inside the caller's open database transaction; no message is visible to background dispatchers until the transaction commits. Thread-safe per scoped `IOutbox` resolution; zero runtime reflection under `NativeAotJsonSerializer`.

### 6. Basic Example
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Persistence;
using Npgsql;

public static async Task StoreOrderAsync(NpgsqlDataSource ds, IOutbox outbox, object evt, CancellationToken ct)
{
    await using var conn = await ds.OpenConnectionAsync(ct);
    await using var tx = await conn.BeginTransactionAsync(ct);
    await outbox.StoreAsync(evt, tx.ToOutboxContext(), ct);
    await tx.CommitAsync(ct);
}
```

### 7. Advanced Example
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Persistence;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;

public static async Task StoreWithEfCoreAsync(DbContext db, IOutbox outbox, object evt, CancellationToken ct)
{
    await using var efTx = await db.Database.BeginTransactionAsync(ct);
    await db.SaveChangesAsync(ct);
    await outbox.StoreAsync(evt, efTx.GetDbTransaction().ToOutboxContext(), ct);
    await efTx.CommitAsync(ct);
}
```

### 8. Best Practices
- Always commit the transaction after `StoreAsync` completes.
- Prefer `NativeAotJsonSerializer` with `UseGeneratedTypes(JsonSerializerContext)` for Native AOT deployments.

### 9. Performance Profile
Amortized `[ThreadStatic] ArrayPoolBufferWriter<byte>` serialization (~448 B total allocation on single-message `StoreAsync` in BenchmarkDotNet). Single parameterized SQL `INSERT`.

### 10. Common Errors
- Passing `null!` as `transaction` triggers Roslyn diagnostic `OUTBOX007` and throws `ArgumentNullException`.

### 11. When to Use
Any single-event transactional write where default metadata suffices.

### 12. When NOT to Use
Do not use for bulk loops—use `StoreAsync<TMessage>(ReadOnlyMemory<TMessage>, ...)` for `UNNEST`/batch throughput, or `Publish<TMessage>()` when attaching correlation/tenant/delay metadata.

---

## `EricksonLopez.Outbox.IOutbox.StoreAsync<TMessage>(ReadOnlyMemory<TMessage>, IOutboxTransactionContext, CancellationToken)`

### 1. Signature
```csharp
ValueTask StoreAsync<TMessage>(
    ReadOnlyMemory<TMessage> messages,
    IOutboxTransactionContext transaction,
    CancellationToken cancellationToken = default) where TMessage : notnull;
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `messages` | `ReadOnlyMemory<TMessage>` | Contiguous slice of message payloads to persist in a single batch. | Each element must be non-null, registered, and within `MaxPayloadSizeInBytes`. Empty memory returns immediately. | Required |
| `transaction` | `IOutboxTransactionContext` | Active open database transaction context. | Must be non-null and open when persisting the batch. | Required |
| `cancellationToken` | `CancellationToken` | Cooperative cancellation token. | Propagated to `IOutboxRepository.InsertBatchAsync`. | `default` |

### 3. Returns
`ValueTask` completing once all records in `messages` have been inserted via `IOutboxRepository.InsertBatchAsync`.

### 4. Exceptions & Failure Contracts
- `ArgumentNullException`: Thrown when `transaction` is `null`.
- `OutboxTypeNotRegisteredException` / `OutboxPayloadTooLargeException`: Enforced per element prior to batch insertion.

### 5. Remarks
Zero intermediate collection copy; delegates directly to storage batch primitives (`UNNEST` in PostgreSQL, chunked multi-row `INSERT` in SQLite/MySQL/MariaDB/SqlServer).

### 6. Basic Example
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Persistence;

public static ValueTask StoreBatchAsync<T>(IOutbox outbox, T[] items, IOutboxTransactionContext tx, CancellationToken ct) where T : notnull
    => outbox.StoreAsync(new ReadOnlyMemory<T>(items), tx, ct);
```

### 7. Advanced Example
```csharp
using System;
using System.Buffers;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Persistence;

public static async ValueTask StorePooledBatchAsync<T>(IOutbox outbox, int count, Func<int, T> factory, IOutboxTransactionContext tx, CancellationToken ct) where T : notnull
{
    var rented = ArrayPool<T>.Shared.Rent(count);
    try
    {
        for (int i = 0; i < count; i++) rented[i] = factory(i);
        await outbox.StoreAsync(new ReadOnlyMemory<T>(rented, 0, count), tx, ct);
    }
    finally
    {
        ArrayPool<T>.Shared.Return(rented, clearArray: true);
    }
}
```

### 8. Best Practices
- Rent arrays from `ArrayPool<T>.Shared` for high-frequency batch ingestion.

### 9. Performance Profile
`O(N)` serialization with zero array copies; PostgreSQL `UNNEST` unrolls arrays at native C speed in one round-trip.

### 10. Common Errors
- Passing an `IEnumerable<T>` without calling `OutboxExtensions.StoreAsync(outbox, enumerable, tx)` resolves to `StoreAsync<IEnumerable<T>>` instead of batching.

### 11. When to Use
Bulk ingestion, CSV/telemetry pipelines, and multi-event command handlers.

### 12. When NOT to Use
Do not use when each message needs distinct `DeliverAt` or per-message `CorrelationId`; call `Publish<T>()` or the explicit metadata overload instead.

---

## `EricksonLopez.Outbox.OutboxMessageBuilder<TMessage>.StoreAsync(CancellationToken)`

### 1. Signature
```csharp
public ValueTask StoreAsync(CancellationToken cancellationToken = default);
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `cancellationToken` | `CancellationToken` | Cooperative cancellation token propagated to storage persistence. | Builder instance must not be already disposed (`StoreAsync()` is single-use); transaction must be configured via `WithTransaction` or `WithAmbientTransaction`. | `default` |

### 3. Returns
`ValueTask` representing the persisted outbox write; automatically disposes the builder and returns rented `MetadataEntry[]` buffers to `ArrayPool<MetadataEntry>.Shared`.

### 4. Exceptions & Failure Contracts
- `ObjectDisposedException`: Thrown if `StoreAsync()` is called more than once on the same builder instance (`BC-023`).
- `InvalidOperationException`: Thrown if neither `.WithTransaction(...)` nor `.WithAmbientTransaction(...)` was configured (`OUTBOX010`).

### 5. Remarks
`OutboxMessageBuilder<TMessage>` is a `sealed class` implementing `IDisposable` (`ADR-037`). Always terminate the fluent chain with `await ...StoreAsync(ct)`.

### 6. Basic Example
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Persistence;

public static ValueTask PublishWithCorrelationAsync<T>(IOutbox outbox, T evt, IOutboxTransactionContext tx, CancellationToken ct) where T : notnull
    => outbox.Publish(evt)
        .WithTransaction(tx)
        .WithCorrelationId(Guid.NewGuid().ToString("N"))
        .StoreAsync(ct);
```

### 7. Advanced Example
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Persistence;

public static ValueTask PublishTenantDelayedAsync<T>(IOutbox outbox, T evt, IOutboxTransactionContextAccessor accessor, CancellationToken ct) where T : notnull
    => outbox.Publish(evt)
        .WithAmbientTransaction(accessor)
        .WithTenantId("tenant-acme")
        .WithCompanyId("company-01")
        .WithHeader("x-region", "eu-west-1")
        .WithDelay(TimeSpan.FromMinutes(5))
        .StoreAsync(ct);
```

### 8. Best Practices
- Use `.WithTenantId(...)` and `.WithCompanyId(...)` so `ITenantBrokerRouter` and PostgreSQL RLS middleware propagate tenant scopes cleanly.

### 9. Performance Profile
Rents header arrays from `ArrayPool<MetadataEntry>.Shared` and returns them deterministically on `StoreAsync` disposal.

### 10. Common Errors
- Abandoning a builder without calling `StoreAsync()` triggers Roslyn `OUTBOX008`.
- Reusing a builder variable across two `StoreAsync()` calls throws `ObjectDisposedException` (`BC-023`).

### 11. When to Use
Whenever you need correlation/causation IDs, custom headers, tenant/company scopes, or delayed delivery (`WithDelay` / `WithDeliverAt`).

### 12. When NOT to Use
Do not use inside tight batch loops where `StoreAsync(ReadOnlyMemory<T>, ...)` avoids per-item builder allocations.

---

## `EricksonLopez.Outbox.Hosting.OutboxServiceCollectionExtensions.AddOutbox(IServiceCollection, Action<OutboxOptions>?)`

### 1. Signature
```csharp
public static IServiceCollection AddOutbox(
    this IServiceCollection services,
    Action<OutboxOptions>? configure = null);
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `services` | `IServiceCollection` | Target dependency injection service collection. | Must be non-null (`ArgumentNullException`). | Required |
| `configure` | `Action<OutboxOptions>?` | Optional configuration delegate for serializer, type resolver, storage, broker, and runtime options. | A valid serializer must be configured via `UseSerializer(...)` before startup validation runs (`OUTBOX005`). | `null` |

### 3. Returns
The same `IServiceCollection` instance for fluent chaining.

### 4. Exceptions & Failure Contracts
- `ArgumentNullException`: Thrown if `services` is `null`.
- Startup validation (`OutboxStartupValidator`) fails fast if required serializer/storage dependencies are misconfigured (`OUTBOX005`).

### 5. Remarks
Idempotent (`TryAddSingleton`/`TryAddScoped`); safe to combine with `AddOutboxDispatcher()` or use standalone for producer-only API pods. Registers `IOutbox`, `ScopedOutboxCollector`, `IOutboxCollector`, `IOutboxPreCommitFlusher`, `IOutboxTransactionContextAccessor`, `IOutboxDispatchContextAccessor`, and `OutboxMetrics`.

### 6. Basic Example
```csharp
using System.Text.Json.Serialization;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.Serialization;
using Microsoft.Extensions.DependencyInjection;

public static void RegisterProducer(IServiceCollection services, JsonSerializerContext jsonCtx)
{
    services.AddOutbox(options =>
    {
        options.UseSerializer(new NativeAotJsonSerializer(jsonCtx));
    });
}
```

### 7. Advanced Example
```csharp
using System;
using System.Text.Json.Serialization;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.Retry;
using EricksonLopez.Outbox.Serialization;
using EricksonLopez.Outbox.Storage.PostgreSql;
using Microsoft.Extensions.DependencyInjection;

public static void RegisterFullStack(IServiceCollection services, JsonSerializerContext jsonCtx, string pgConn)
{
    services.AddOutbox(options =>
    {
        options.UseSerializer(new NativeAotJsonSerializer(jsonCtx));
        options.UseRlsAwarePostgreSql(pgConn, pg => pg.EnableSessionContextPropagation = true);
        options.ConfigureRuntimeOptions(rt =>
        {
            rt.DeleteOnDispatch = true;
            rt.MaxPayloadSizeInBytes = 512 * 1024;
        });
    });
    services.AddOutboxDispatcher(d => d.BatchSize = 200);
}
```

### 8. Best Practices
- Call `UseGeneratedTypes(MyJsonContext.Default)` inside `AddOutbox` to validate `[OutboxMessage]` coverage at startup.

### 9. Performance Profile
Zero runtime assembly scanning; `IBrokerSelector` and `IOutboxMessageTypeResolver` use frozen lookup tables.

### 10. Common Errors
- Omitting `UseSerializer(...)` triggers compile-time error `OUTBOX005`.

### 11. When to Use
Every producer or worker application consuming `EricksonLopez.Outbox`.

### 12. When NOT to Use
Do not call `AddOutboxDispatcher()` in serverless functions or producer-only APIs that should not run background polling threads.

---

## `EricksonLopez.Outbox.Persistence.IOutboxRepository.FetchPendingAsync(int, CancellationToken)`

### 1. Signature
```csharp
ValueTask<IReadOnlyList<OutboxMessage>> FetchPendingAsync(
    int batchSize,
    CancellationToken cancellationToken = default);
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `batchSize` | `int` | Maximum number of `Pending` (`0`) or retry-eligible `Failed` (`3`) rows to claim atomically. | Must be strictly positive (`> 0`). | Required |
| `cancellationToken` | `CancellationToken` | Cooperative cancellation token. | Propagated to the underlying ADO.NET / MongoDB command. | `default` |

### 3. Returns
`ValueTask<IReadOnlyList<OutboxMessage>>` containing claimed rows transitioned to `InFlight` (1) with incremented `FencingToken`.

### 4. Exceptions & Failure Contracts
- Provider database exceptions (`NpgsqlException`, `SqlException`, `SqliteException`, etc.) on transient connectivity failure, retried by `OutboxDispatcherOptions.DbRetryMaxAttempts`.

### 5. Remarks
Uses `FOR UPDATE SKIP LOCKED` (PostgreSQL, MySQL, MariaDB, Oracle), `WITH (UPDLOCK, READPAST)` (SQL Server), or atomic `FindOneAndUpdate` (MongoDB) for lock-free horizontal scaling.

### 6. Basic Example
```csharp
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Persistence;

public static async Task<int> ClaimCountAsync(IOutboxRepository repo, CancellationToken ct)
{
    var batch = await repo.FetchPendingAsync(batchSize: 50, ct);
    return batch.Count;
}
```

### 7. Advanced Example
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Persistence;

public static async Task ClaimAndRenewAsync(IOutboxRepository repo, CancellationToken ct)
{
    var batch = await repo.FetchPendingAsync(batchSize: 100, ct);
    if (batch.Count > 0)
    {
        await repo.RenewLeaseAsync(batch, TimeSpan.FromMinutes(2), ct);
        await repo.MarkAsDispatchedAsync(batch, ct);
    }
}
```

### 8. Best Practices
- Pair long-running dispatches with `RenewLeaseAsync` (enabled by default in `OutboxDispatcherOptions.EnableAutoLeaseRenewal`).

### 9. Performance Profile
Single atomic `CTE + UPDATE ... RETURNING` round-trip per batch; `O(batchSize)` memory.

### 10. Common Errors
- Configuring `batchSize <= 0` or exceeding database parameter limits.

### 11. When to Use
Dispatcher polling loops, `ManualOutboxDispatcher`, or custom worker hosts.

### 12. When NOT to Use
Do not call directly from request handlers; use `IOutbox.StoreAsync` for writes and `ManualOutboxDispatcher` for on-demand draining.

---

## `EricksonLopez.Outbox.DispatchResult` (`Ok`, `FailAndRetry`, `FailFatal`, `ThrowIfInvalid`)

### 1. Signature
```csharp
public readonly record struct DispatchResult(
    bool Success,
    bool ShouldRetry,
    Exception? Error,
    bool IncrementRetryCount)
{
    public static DispatchResult Ok();
    public static DispatchResult FailAndRetry(Exception ex);
    public static DispatchResult FailAndRetry(Exception ex, bool incrementRetryCount);
    public static DispatchResult FailFatal(Exception ex);
    public static DispatchResult FailFatal(Guid messageId, int retryCount, string reason);
    public static DispatchResult FailFatal(string reason);
    public void ThrowIfInvalid();
}
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `ex` | `Exception` | Transport or fatal exception describing the dispatch failure. | Must be non-null when calling `FailAndRetry(Exception)` or `FailFatal(Exception)`. | Required |
| `incrementRetryCount` | `bool` | Controls whether the failure consumes an attempt from `MaxRetryCount`. | Set `false` for rate limiting (HTTP `429`) or open circuit breakers; `true` counts toward DLQ threshold. | `true` (overload without bool) |
| `messageId` | `Guid` | Outbox message identifier embedded into `OutboxDispatchException` on fatal rejection. | Must identify the failing `OutboxMessage` (overload with `messageId`). | Required (overload) |
| `retryCount` | `int` | Current attempt counter recorded in fatal failure diagnostics. | Must be non-negative (`>= 0`). | Required (overload) |
| `reason` | `string` | Human-readable fatal failure reason recorded in DLQ diagnostics. | Must be non-empty when using string `FailFatal` factories. | Required (overload) |

### 3. Returns
Immutable `DispatchResult` value representing the terminal outcome of `IBrokerPublisher.PublishRawAsync`.

### 4. Exceptions & Failure Contracts
- `ThrowIfInvalid()`: Throws `InvalidOperationException` when a `DispatchResult` is in the invalid `default(DispatchResult)` state (`Success == false && ShouldRetry == false && Error == null`).

### 5. Remarks
Zero-allocation `readonly record struct`. Enforced at compile time by `OUTBOX012` so publishers never return `default`.

### 6. Basic Example
```csharp
using System;
using EricksonLopez.Outbox;

public static DispatchResult MapOutcome(bool ok, bool transient, Exception? ex)
    => ok ? DispatchResult.Ok()
     : transient ? DispatchResult.FailAndRetry(ex ?? new TimeoutException())
     : DispatchResult.FailFatal(ex ?? new InvalidOperationException("Fatal"));
```

### 7. Advanced Example
```csharp
using System;
using EricksonLopez.Outbox;

public static DispatchResult HandleBrokerError(Guid msgId, int attempts, int httpStatus, Exception ex)
    => httpStatus == 429 ? DispatchResult.FailAndRetry(ex, incrementRetryCount: false)
     : httpStatus >= 500 ? DispatchResult.FailAndRetry(ex)
     : DispatchResult.FailFatal(msgId, attempts, $"Rejected with status {httpStatus}");
```

### 8. Best Practices
- Use `FailAndRetry(ex, incrementRetryCount: false)` for 429 rate-limits or open circuit breakers.

### 9. Performance Profile
`0 B` heap allocation on `Ok()` (value type).

### 10. Common Errors
- Returning `default(DispatchResult)` triggers `OUTBOX012` and dead-letters messages without error details.

### 11. When to Use
Every `IBrokerPublisher` and `ITypedBrokerPublisher` implementation.

### 12. When NOT to Use
Never throw raw exceptions from `PublishRawAsync` to signal broker failures—always return a `DispatchResult` factory value.

---

## `EricksonLopez.Outbox.OpenTelemetry.OutboxW3CTracePropagator`

### 1. Signature
```csharp
public static class OutboxW3CTracePropagator
{
    public const string TraceParentHeader = "traceparent";
    public const string TraceStateHeader = "tracestate";
    public const string BaggageHeader = "baggage";

    public static void InjectTraceHeaders(IDictionary<string, string> headers, Activity? activity = null);
    public static bool TryExtractTraceContext(
        IReadOnlyDictionary<string, string>? headers,
        out ActivityContext parentContext,
        out IReadOnlyList<KeyValuePair<string, string?>> baggage);
    public static Activity? StartConsumerActivity(
        string messageType,
        string messageId,
        IReadOnlyDictionary<string, string>? headers = null,
        string? correlationId = null,
        string? brokerSystemName = null);
}
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `headers` | `IDictionary<string, string>` / `IReadOnlyDictionary<string, string>?` | Message header map carrying W3C `traceparent`, `tracestate`, and `baggage`. | Non-null required for `InjectTraceHeaders`; `null` or empty tolerated in `TryExtractTraceContext` and `StartConsumerActivity`. | Required / `null` |
| `activity` | `Activity?` | Optional source activity whose W3C trace context is injected. | Falls back to `Activity.Current` when `null`. | `null` |
| `messageType` | `string` | Event type name tagged onto the started consumer `Activity`. | Must not be null or whitespace (`ArgumentException`) in `StartConsumerActivity`. | Required |
| `messageId` | `string` | Unique message identifier tagged onto the started consumer `Activity`. | Must not be null or whitespace (`ArgumentException`) in `StartConsumerActivity`. | Required |
| `correlationId` | `string?` | Optional correlation identifier attached as a span tag. | Recorded only when non-null. | `null` |
| `brokerSystemName` | `string?` | Optional messaging system tag (e.g., `"kafka"`, `"rabbitmq"`). | Defaults to `"outbox"` semantics when omitted. | `null` |

### 3. Returns
`StartConsumerActivity` returns a caller-owned `Activity?` (`ActivityKind.Consumer`), or `null` if no listener is sampling.

### 4. Exceptions & Failure Contracts
- `ArgumentNullException`: Thrown when `headers` is `null` in `InjectTraceHeaders`.
- `ArgumentException`: Thrown when `messageType` or `messageId` is null/whitespace in `StartConsumerActivity`.

### 5. Remarks
Pure BCL `System.Diagnostics.Activity` W3C propagation—zero reflection, Native AOT compatible. Always wrap the returned `Activity?` in `using`.

### 6. Basic Example
```csharp
using System.Collections.Generic;
using EricksonLopez.Outbox.OpenTelemetry;

public static void PropagateTrace(IDictionary<string, string> headers)
{
    OutboxW3CTracePropagator.InjectTraceHeaders(headers);
    _ = OutboxW3CTracePropagator.TryExtractTraceContext((IReadOnlyDictionary<string, string>)headers, out _, out _);
}
```

### 7. Advanced Example
```csharp
using System.Collections.Generic;
using EricksonLopez.Outbox.OpenTelemetry;

public static void TraceConsumer(string msgType, string msgId, IReadOnlyDictionary<string, string> headers)
{
    using var activity = OutboxW3CTracePropagator.StartConsumerActivity(
        msgType, msgId, headers, correlationId: "corr-1", brokerSystemName: "kafka");
}
```

### 8. Best Practices
- Always dispose the `Activity?` returned by `StartConsumerActivity` with `using` so spans stop deterministically.

### 9. Performance Profile
Zero allocations when no `ActivityListener` is sampling (`StartActivity` returns `null`).

### 10. Common Errors
- Forgetting `using` on `StartConsumerActivity`, causing `Activity.Current` leaks across async continuations.

### 11. When to Use
Distributed tracing across async Outbox publication and Inbox consumer boundaries.

### 12. When NOT to Use
Do not duplicate spans manually if your broker client already injects/extracts identical W3C headers on the same hop.

---

## `EricksonLopez.Inbox.IInboxStore` (`TryClaimAsync`, `CompleteAsync`, `ReleaseAsync`, `HasBeenProcessedAsync`, `PurgeExpiredEntriesAsync`)

### 1. Signature
```csharp
public interface IInboxStore
{
    ValueTask<InboxClaimResult> TryClaimAsync(
        IInboxEntry entry,
        TimeSpan leaseDuration,
        IInboxTransactionContext? transaction = null,
        CancellationToken cancellationToken = default);

    ValueTask<bool> CompleteAsync(
        string messageId,
        string consumerName,
        IInboxTransactionContext? transaction = null,
        CancellationToken cancellationToken = default);

    ValueTask<bool> ReleaseAsync(
        string messageId,
        string consumerName,
        IInboxTransactionContext? transaction = null,
        CancellationToken cancellationToken = default);

    ValueTask<bool> HasBeenProcessedAsync(
        string messageId,
        string consumerName,
        CancellationToken cancellationToken = default);

    ValueTask<int> PurgeExpiredEntriesAsync(
        DateTimeOffset olderThan,
        CancellationToken cancellationToken = default);
}
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `entry` | `IInboxEntry` | Immutable `InboxEntry(messageId, consumerName, processedAt)` describing the incoming claim. | Must be non-null with non-empty `MessageId` and `ConsumerName`. | Required |
| `leaseDuration` | `TimeSpan` | Duration for `locked_until` before an abandoned `InProgress` claim may be stolen by another worker. | Must be positive (`> TimeSpan.Zero`). | Required |
| `messageId` | `string` | Unique inbound message identifier for completion/release/check operations. | Must be non-null and non-empty. | Required |
| `consumerName` | `string` | Logical consumer identifier scoping deduplication per handler. | Must be non-null and non-empty. | Required |
| `transaction` | `IInboxTransactionContext?` | Optional relational transaction (`tx.ToInboxContext()`) for atomic side-effect + completion commits. | Must belong to an open connection matching the inbox store when non-null. | `null` |
| `olderThan` | `DateTimeOffset` | Cutoff timestamp for batched deletion of `Completed` entries. | Only expired `Completed` rows older than `olderThan` are purged. | Required |
| `cancellationToken` | `CancellationToken` | Cooperative cancellation token. | Propagated to the store command. | `default` |

### 3. Returns
- `TryClaimAsync`: `InboxClaimResult.Claimed`, `AlreadyInProgress`, or `AlreadyCompleted`.
- `CompleteAsync` / `ReleaseAsync` / `HasBeenProcessedAsync`: `bool`.
- `PurgeExpiredEntriesAsync`: `int` count of purged rows.

### 4. Exceptions & Failure Contracts
- Guard exceptions on null/empty `messageId` or `consumerName`.
- When wrapped by `DefaultInboxConsumerFilter` / `IdempotencyChecker`, `InboxClaimResult.AlreadyInProgress` throws `InboxMessageInProgressException` so brokers NACK/requeue rather than ACKing prematurely.

### 5. Remarks
Implemented across 7 database backends (`PostgreSql`, `SqlServer`, `MySql`, `MariaDb`, `Oracle`, `Sqlite`, `EntityFrameworkCore`) plus `InMemoryInboxStore`. Each relational backend enforces single-roundtrip atomic claim/steal semantics.

### 6. Basic Example
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox;

public static async Task ProcessWithInboxAsync(IInboxStore store, string msgId, CancellationToken ct)
{
    var claim = await store.TryClaimAsync(new InboxEntry(msgId, "billing", DateTimeOffset.UtcNow), TimeSpan.FromMinutes(5), null, ct);
    if (claim != InboxClaimResult.Claimed) return;
    await store.CompleteAsync(msgId, "billing", null, ct);
}
```

### 7. Advanced Example
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox;
using EricksonLopez.Inbox.Persistence;

public static async Task ProcessTransactionalAsync(IInboxStore store, string msgId, IInboxTransactionContext tx, CancellationToken ct)
{
    var claim = await store.TryClaimAsync(new InboxEntry(msgId, "orders", DateTimeOffset.UtcNow), TimeSpan.FromMinutes(2), tx, ct);
    if (claim == InboxClaimResult.AlreadyInProgress) throw new InboxMessageInProgressException(msgId, "orders");
    if (claim == InboxClaimResult.AlreadyCompleted) return;
    try
    {
        await store.CompleteAsync(msgId, "orders", tx, ct);
    }
    catch
    {
        await store.ReleaseAsync(msgId, "orders", tx, ct);
        throw;
    }
}
```

### 8. Best Practices
- Prefer `IInboxConsumerFilter` / `IIdempotencyChecker` for automatic `TryClaim` -> `Complete` / `Release` lifecycle management.

### 9. Performance Profile
Single SQL statement per phase (`ON CONFLICT DO UPDATE` / `MERGE` / `INSERT IGNORE`); batched `PurgeExpiredEntriesAsync` avoids lock escalation.

### 10. Common Errors
- Returning `true`/ACKing to a message broker on `AlreadyInProgress`, which drops messages if the active worker crashes before completion.

### 11. When to Use
Every consumer handling At-Least-Once messages or HTTP `Idempotency-Key` endpoints.

### 12. When NOT to Use
Do not use `IInboxStore` on producer-side outbox storage—use `IOutbox` and `IOutboxRepository`.

---

## `EricksonLopez.Inbox.IInboxDeadLetterStore` (`RecordDeadLetterAsync`, `ReplayAsync`, `ReplayBatchAsync`, `PurgeAsync`, `GetMetricsAsync`)

### 1. Signature
```csharp
public interface IInboxDeadLetterStore
{
    ValueTask RecordDeadLetterAsync(InboxDeadLetterEntry entry, CancellationToken cancellationToken = default);
    ValueTask<IReadOnlyList<InboxDeadLetterEntry>> GetDeadLettersAsync(int limit = 100, int offset = 0, string? messageType = null, CancellationToken cancellationToken = default);
    ValueTask<InboxDeadLetterEntry?> GetByIdAsync(Guid id, CancellationToken cancellationToken = default);
    ValueTask<bool> ReplayAsync(Guid id, CancellationToken cancellationToken = default);
    ValueTask<int> ReplayBatchAsync(IReadOnlyCollection<Guid> ids, CancellationToken cancellationToken = default);
    ValueTask<int> PurgeAsync(DateTimeOffset? failedBefore = null, string? messageType = null, CancellationToken cancellationToken = default);
    ValueTask<InboxDeadLetterMetrics> GetMetricsAsync(CancellationToken cancellationToken = default);
}
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `entry` | `InboxDeadLetterEntry` | Quarantined consumer payload, error diagnostics, retry count, and optional `TenantId` / `CompanyId`. | Must be non-null with valid payload and metadata (`RecordDeadLetterAsync`). | Required |
| `limit` | `int` | Maximum dead-letter entries returned per page (`GetDeadLettersAsync`). | Must be positive (`> 0`). | `100` |
| `offset` | `int` | Zero-based pagination offset (`GetDeadLettersAsync`). | Must be non-negative (`>= 0`). | `0` |
| `id` | `Guid` | Dead-letter entry identifier to inspect (`GetByIdAsync`) or replay (`ReplayAsync`). | Must identify the target row in `inbox_dead_letters`. | Required |
| `ids` | `IReadOnlyCollection<Guid>` | Batch of dead-letter identifiers to replay atomically (`ReplayBatchAsync`). | Must be non-null. | Required |
| `failedBefore` | `DateTimeOffset?` | Optional upper timestamp filter for `PurgeAsync`. | When `null`, matches entries regardless of failure timestamp. | `null` |
| `messageType` | `string?` | Optional message type filter for `GetDeadLettersAsync` / `PurgeAsync`. | When `null`, matches all message types. | `null` |
| `cancellationToken` | `CancellationToken` | Cooperative cancellation token. | Propagated to underlying storage calls. | `default` |

### 3. Returns
`ValueTask` / `ValueTask<bool>` / `ValueTask<int>` / `ValueTask<InboxDeadLetterMetrics>` depending on the administrative operation.

### 4. Exceptions & Failure Contracts
- Validates non-null `entry` / `ids` and safe SQL identifiers (`^[a-zA-Z0-9_]+$`).

### 5. Remarks
Implemented by `PostgreSqlInboxDeadLetterStore` (with PostgreSQL Row-Level Security policies via `BuildRlsDeadLetterTableDdl`) and `InMemoryInboxDeadLetterStore`.

### 6. Basic Example
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox;
using EricksonLopez.Inbox.Storage;

public static async Task ReplayInboxDlqAsync(CancellationToken ct)
{
    IInboxDeadLetterStore store = new InMemoryInboxDeadLetterStore();
    var id = Guid.NewGuid();
    await store.RecordDeadLetterAsync(new InboxDeadLetterEntry(id, "order.created.v1", "{}", DateTimeOffset.UtcNow, 3, DateTimeOffset.UtcNow, "Timeout"), ct);
    await store.ReplayAsync(id, ct);
}
```

### 7. Advanced Example
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox;

public static async Task<InboxDeadLetterMetrics> AuditAndPurgeAsync(IInboxDeadLetterStore store, CancellationToken ct)
{
    var metrics = await store.GetMetricsAsync(ct);
    await store.PurgeAsync(DateTimeOffset.UtcNow.AddDays(-30), messageType: null, ct);
    return metrics;
}
```

### 8. Best Practices
- Monitor `GetMetricsAsync().DeadLetterCount` and `OldestDeadLetterAt` via operational dashboards.

### 9. Performance Profile
Atomic PostgreSQL CTE replay (`BuildReplaySingleSql()`) executes in a single database round-trip.

### 10. Common Errors
- Replaying without fixing the downstream root cause, causing immediate re-quarantine.

### 11. When to Use
Consumer-side poison-message inspection, RLS-isolated multi-tenant DLQ administration, and replay tooling.

### 12. When NOT to Use
Do not confuse with `IDeadLetterRepository`, which stores **producer/dispatcher-side** outbox dead letters.

---

## `EricksonLopez.Inbox.AspNetCore.InboxAspNetCoreExtensions.RequireIdempotency`

### 1. Signature
```csharp
public static RouteHandlerBuilder RequireIdempotency(
    this RouteHandlerBuilder builder,
    string headerName = "Idempotency-Key");

public static RouteGroupBuilder RequireIdempotency(
    this RouteGroupBuilder builder,
    string headerName = "Idempotency-Key");
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `builder` | `RouteHandlerBuilder` / `RouteGroupBuilder` | Minimal API route handler or route group builder to protect with two-phase idempotency. | Must be non-null (`ArgumentNullException`). | Required |
| `headerName` | `string` | HTTP request header name carrying the caller-supplied idempotency key. | Must be non-empty when overriding the RFC-style header name. | `"Idempotency-Key"` |

### 3. Returns
The original `RouteHandlerBuilder` or `RouteGroupBuilder` for fluent Minimal API chaining.

### 4. Exceptions & Failure Contracts
- `ArgumentNullException`: Thrown when `builder` is `null`.
- Runtime endpoint filter returns `409 Conflict` when a concurrent request with the same key holds an active lease (`AlreadyInProgress`), or replays stored idempotency state on `AlreadyCompleted`.

### 5. Remarks
Wraps requests with `IdempotentEndpointFilter` backed by the configured `IInboxStore` / `IInboxConsumerFilter`.

---

## `EricksonLopez.Inbox.Events.EventInboxServiceCollectionExtensions.AddIdempotentEventHandler<TEvent, THandler>`

### 1. Signature
```csharp
public static IServiceCollection AddIdempotentEventHandler<TEvent, THandler>(
    this IServiceCollection services,
    string? consumerName = null)
    where TEvent : class, IEvent
    where THandler : class, IEventHandler<TEvent>;
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `services` | `IServiceCollection` | Target dependency injection container. | Must be non-null (`ArgumentNullException`). | Required |
| `consumerName` | `string?` | Optional logical consumer identifier used to scope deduplication per handler. | Defaults to the handler type name when `null`. | `null` |

### 3. Returns
The configured `IServiceCollection` instance for fluent chaining.

### 4. Exceptions & Failure Contracts
- `ArgumentNullException`: Thrown when `services` is `null`.

### 5. Remarks
Decorates `IEventHandler<TEvent>` with `IdempotentEventHandler<TEvent>` (AOT-friendly via `[DynamicallyAccessedMembers(PublicConstructors)]`).

---

## `EricksonLopez.Inbox.PostgreSql.PostgreSqlInboxServiceCollectionExtensions.AddPostgreSqlInbox`

### 1. Signature
```csharp
public static IServiceCollection AddPostgreSqlInbox(
    this IServiceCollection services,
    Action<PostgreSqlInboxOptions>? configure = null);
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `services` | `IServiceCollection` | Target dependency injection container. | Must be non-null (`ArgumentNullException`). | Required |
| `configure` | `Action<PostgreSqlInboxOptions>?` | Optional configuration delegate for connection string, table names, schema, and PostgreSQL RLS options. | When `null`, binds default `PostgreSqlInboxOptions`. | `null` |

### 3. Returns
The configured `IServiceCollection` instance registering `PostgreSqlInboxStore` (`IInboxStore`) and `PostgreSqlInboxDeadLetterStore` (`IInboxDeadLetterStore`).

### 4. Exceptions & Failure Contracts
- `ArgumentNullException`: Thrown when `services` is `null`.

### 5. Remarks
Atomic single-roundtrip `INSERT ... ON CONFLICT DO UPDATE` claim/steal semantics with shared-schema PostgreSQL Row-Level Security support.

---

## Satellite Storage, Broker, Serialization & Integration Reference

The table below maps the remaining `EricksonLopez.Inbox.*` and `EricksonLopez.Outbox.*` packages to their primary entry-point types. Full signature and overload coverage for all 44 packages is indexed in [`docs/showcase/api-inventory.md`](showcase/api-inventory.md).

| Package | Primary Entry-Point Types |
|---|---|
| `EricksonLopez.Inbox.SqlServer` | `SqlServerInboxServiceCollectionExtensions` |
| `EricksonLopez.Inbox.MySql` | `MySqlInboxServiceCollectionExtensions` |
| `EricksonLopez.Inbox.MariaDb` | `MariaDbInboxServiceCollectionExtensions` |
| `EricksonLopez.Inbox.Oracle` | `OracleInboxServiceCollectionExtensions` |
| `EricksonLopez.Inbox.Sqlite` | `SqliteInboxServiceCollectionExtensions` |
| `EricksonLopez.Inbox.EntityFrameworkCore` | `EntityFrameworkCoreInboxServiceCollectionExtensions`, `InboxModelBuilderExtensions` |
| `EricksonLopez.Outbox.EntityFrameworkCore` | `OutboxModelBuilderExtensions` |
| `EricksonLopez.Outbox.Events` | `EventsOutboxServiceCollectionExtensions`, `OutboxCloudEventBridgeExtensions` |
| `EricksonLopez.Outbox.Storage.PostgreSql` | `PostgreSqlOutboxSetup`, `PostgreSqlOutboxRepository`, `PostgreSqlDeadLetterRepository`, `RlsAwarePostgreSqlOutboxStorage` |
| `EricksonLopez.Outbox.Storage.SqlServer` | `SqlServerOutboxSetup`, `SqlServerOutboxRepository`, `SqlServerDeadLetterRepository` |
| `EricksonLopez.Outbox.Storage.MySql` | `MySqlOutboxSetup`, `MySqlOutboxRepository`, `MySqlDeadLetterRepository` |
| `EricksonLopez.Outbox.Storage.MariaDb` | `MariaDbOutboxSetup`, `MariaDbOutboxRepository`, `MariaDbDeadLetterRepository` |
| `EricksonLopez.Outbox.Storage.Oracle` | `OracleOutboxSetup`, `OracleOutboxRepository`, `OracleDeadLetterRepository` |
| `EricksonLopez.Outbox.Storage.Sqlite` | `SqliteOutboxSetup`, `SqliteOutboxRepository`, `SqliteDeadLetterRepository` |
| `EricksonLopez.Outbox.Storage.MongoDb` | `MongoDbOutboxExtensions`, `MongoDbOutboxRepository`, `MongoDbDeadLetterRepository` |
| `EricksonLopez.Outbox.Brokers.RabbitMQ` | `RabbitMQBrokerPublisher` |
| `EricksonLopez.Outbox.Brokers.Kafka` | `KafkaBrokerPublisher` |
| `EricksonLopez.Outbox.Brokers.AzureServiceBus` | `AzureServiceBusBrokerPublisher` |
| `EricksonLopez.Outbox.Brokers.AzureEventHubs` | `AzureEventHubsBrokerPublisher` |
| `EricksonLopez.Outbox.Brokers.AwsSqs` | `AwsSqsBrokerPublisher` |
| `EricksonLopez.Outbox.Brokers.GooglePubSub` | `GooglePubSubBrokerPublisher` |
| `EricksonLopez.Outbox.Brokers.Nats` | `NatsBrokerPublisher` |
| `EricksonLopez.Outbox.Brokers.RedisStreams` | `RedisStreamsBrokerPublisher` |
| `EricksonLopez.Outbox.MassTransit` | `MassTransitOutboxServiceCollectionExtensions` |
| `EricksonLopez.Outbox.Mediator` | `OutboxMediatorServiceCollectionExtensions` |
| `EricksonLopez.Outbox.MediatR` | `OutboxMediatRServiceCollectionExtensions` |
| `EricksonLopez.Outbox.NServiceBus` | `NServiceBusOutboxExtensions` |
| `EricksonLopez.Outbox.Rebus` | `RebusOutboxConfigurationExtensions` |
| `EricksonLopez.Outbox.Brighter` | `BrighterOutboxServiceCollectionExtensions` |
| `EricksonLopez.Outbox.Dapr` | `DaprOutboxExtensions` |
| `EricksonLopez.Outbox.Serialization.MessagePack` | `MessagePackOutboxSerializationExtensions` |
| `EricksonLopez.Outbox.Serialization.Protobuf` | `ProtobufOutboxSerializationExtensions` |
| `EricksonLopez.Outbox.Aspire` | `OutboxAspireExtensions` |
| `EricksonLopez.Outbox.Testing` | `TestingOutboxExtensions` |
