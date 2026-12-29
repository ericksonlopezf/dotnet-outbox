<!-- Copyright © Erickson Lopez. MIT License. -->

# Functional Map — Archetype III Dual-Family Pipeline (`EricksonLopez.Outbox` + `EricksonLopez.Inbox`)

> **Purpose:** Models the end-to-end Archetype III execution topology across all 44 `src/` packages (`EricksonLopez.Outbox.*`, `EricksonLopez.Inbox.*`, `EricksonLopez.Outbox.Analyzers`, and `EricksonLopez.Outbox.SourceGenerators`), grounded strictly in the [Public API Inventory](./api-inventory.md).

---

## 1. The 5 Formal Invariant Axes

### 1.1. Caller Preconditions
- **Active Transaction Boundary (`IOutboxTransactionContext`)**: Every producer write (`IOutbox.StoreAsync`, `OutboxMessageBuilder<T>.StoreAsync`, `ScopedOutboxCollector.FlushBeforeCommitAsync`) requires an open local transaction (`DbTransactionContext`, `OutboxTransactionContext<TConn, TTx>`, or `MongoDbTransactionContext`). `PostgreSqlOutboxRepository.InsertBulkAsync` enforces `DbTransaction != null` when an existing connection is provided (`BC-024`).
- **Compile-Time Message Contracts**: Message types stored in the outbox must carry `[OutboxMessage("alias")]`, expose a `public Guid Id` property (`OUTBOX001`), and be registered in a source-generated `JsonSerializerContext` (`OUTBOX013`) or explicit `IOutboxMessageTypeResolver`.
- **Identifier & Bounds Hygiene**: `SchemaName` and `TableName` must match `^[a-zA-Z0-9_]+$` (`BC-022`). Payloads and headers must stay within `OutboxRuntimeOptions.MaxPayloadSizeInBytes` and `MaxHeaderSizeInBytes`.
- **Single-Use Builder**: `OutboxMessageBuilder<TMessage>` is disposed on `StoreAsync()` and throws `ObjectDisposedException` on reuse (`BC-023`).

### 1.2. Atomicity & Consistency Boundary
- **Producer Atomicity**: Domain aggregate state and `OutboxMessage` rows share the same ACID commit (`DbTransaction` or MongoDB `IClientSessionHandle`). On rollback, zero phantom messages exist.
- **Consumer Two-Phase Atomicity**: `IInboxStore.TryClaimAsync` inserts or steals an expired `InProgress` row atomically before side effects execute, and `CompleteAsync` marks `InboxEntryStatus.Completed` within the consumer's `IInboxTransactionContext` (or triggers `ReleaseAsync` on failure).

### 1.3. Failure Model (`DispatchResult` vs. Guard Exceptions)
- **Expected Transport Outcomes**: `IBrokerPublisher.PublishRawAsync` and `ITypedBrokerPublisher.PublishAsync` return `DispatchResult` (`Ok()`, `FailAndRetry(ex)`, `FailAndRetry(ex, incrementRetryCount)`, `FailFatal(...)`) rather than using exceptions for broker retry control flow (`OUTBOX012`).
- **Guard & Contract Exceptions**: Invalid arguments, unregistered types (`OutboxTypeNotRegisteredException`), oversized payloads/headers (`OutboxPayloadTooLargeException`, `OutboxHeadersTooLargeException`), serialization faults (`OutboxSerializationException`), open circuit breakers (`CircuitBreakerOpenException`), and concurrent in-flight inbox deliveries (`InboxMessageInProgressException`, HTTP `409 Conflict` via `IdempotentEndpointFilter`) fail explicitly.
- **Credential & Secret Redaction**: `IErrorSanitizer` (`DefaultErrorSanitizer.Sanitize`) masks passwords, tokens, SAS signatures, and sensitive JSON fields before persisting error strings or dead-letter payloads (`BC-026`).

### 1.4. Temporal Semantics
- **Scheduled Delivery**: `WithDelay` and `WithDeliverAt` set `DeliverAt` (UTC), bounded by `OutboxRuntimeOptions.MaxMessageAge`.
- **Adaptive Polling & Wakeup**: `OutboxDispatcherOptions.PollingInterval` backs off when idle and snaps to active draining on `IPollerWakeup.WakeUp()` or `PostgresNotificationListener`.
- **Monotonic Lease Fencing**: `FetchPendingAsync` increments `FencingToken` (`fencing_token`) and sets `owner_id`. `OutboxChannel` renews active leases via `IOutboxRepository.RenewLeaseAsync` at `ReclaimTimeout / 3`, while stale crashes are reclaimed via `ReclaimStaleMessagesAsync` after `ReclaimTimeout`.
- **Inbox Claim Leases & Retention**: `InboxOptions.ClaimLeaseDuration` bounds `locked_until` on `InProgress` entries; `OutboxCleanupOptions.RetentionPeriod` and `InboxOptions.RetentionPeriod` govern batched archival purges.

### 1.5. Safety & Liveness Guarantees Under Concurrency
- **Zero Duplicate Worker Claims**: Relational stores claim batches atomically with `FOR UPDATE SKIP LOCKED` (PostgreSQL, MySQL, MariaDB, Oracle), `WITH (UPDLOCK, READPAST)` (SQL Server), or `FindOneAndUpdate` (MongoDB).
- **Split-Brain Prevention (Kleppmann Fencing)**: `MarkAsDispatchedAsync`, `MarkAsFailedAsync`, `RenewLeaseAsync`, and `ReleaseInFlightAsync` verify `owner_id` and `fencing_token` predicates so a stalled worker whose lease expired cannot overwrite a newer worker's state.
- **Head-of-Line Protection**: Messages exceeding `MaxRetryCount` or returning `DispatchResult.FailFatal` transition to `OutboxMessageStatus.DeadLettered` (`state = 4`, `BC-025`) and `IDeadLetterRepository`, preserving liveness for healthy messages.

---

## 2. Archetype III 8-Stage Pipeline (`flowchart LR`)

```mermaid
flowchart LR
    S1["1. Command and Event Entry (IOutbox / Publish)"] --> S2["2. Domain Processing and AOT Serialization"]
    S2 --> S3["3. Atomic Local Persistence (DbTransaction / UNNEST)"]
    S3 --> S4["4. Background Polling and Lease Fencing (SKIP LOCKED)"]
    S4 --> S5["5. Broker Publication and W3C Trace Propagation"]
    S5 --> S6["6. Consumer Ingestion and Two-Phase Inbox Claim"]
    S6 --> S7["7. Ack, Lease Recovery and Dead-Letter Quarantine"]
    S7 --> S8["8. Retention Cleanup and DLQ Replay"]
```

---

## 3. Per-Transition Contracts (Stages 1 to 8)

| Stage | Input Type | Responsible Component | Observable Mutation / Side Effect | Output Type |
|---|---|---|---|---|
| **1. Command/Event Entry** | Domain command / `TMessage` / `IEvent` / `INotification` | `IOutbox`, `OutboxMessageBuilder<T>`, `IOutboxCollector`, `OutboxEventPublisher`, `OutboxNotificationHandler<T>` | Validates non-null message, transaction scope, rate limit (`MaxStoreRatePerSecond`), and builder single-use state (`BC-023`) | Serialized `OutboxMessage` draft |
| **2. Domain Processing & Serialization** | `TMessage`, `OutboxMessageMetadata` | `PublishDomainEventsInterceptor`, `IOutboxSerializer` (`NativeAotJsonSerializer`, `MessagePackOutboxSerializer`, `ProtobufOutboxSerializer`), `IOutboxMessageTypeResolver`, `OutboxTypeMappingGenerator` | Resolves `[OutboxMessage]` alias in `O(1)`, serializes payload/headers into pooled buffers, enforces `MaxPayloadSizeInBytes` / `MaxHeaderSizeInBytes` | `OutboxMessage` (`Status = Pending`) |
| **3. Atomic Local Persistence** | `OutboxMessage` / `ReadOnlyMemory<OutboxMessage>`, `IOutboxTransactionContext` | `IOutboxRepository` (`PostgreSqlOutboxRepository`, `SqlServerOutboxRepository`, `SqliteOutboxRepository`, `EntityFrameworkCoreOutboxRepository`, `MongoDbOutboxRepository`, etc.), `ScopedOutboxCollector.FlushBeforeCommitAsync` | Executes parameterized `INSERT` / `UNNEST` / bulk insert inside caller transaction; commits atomically with business state | Durable `Pending` row (`state = 0`, `fencing_token = 0`) |
| **4. Polling & Partitioned Dispatch** | `batchSize`, `ReclaimTimeout` | `OutboxDispatcherBackgroundService`, `IPollerWakeup`, `PostgresNotificationListener`, `ManualOutboxDispatcher`, `IOutboxRepository.FetchPendingAsync` | Claims non-overlapping rows (`SKIP LOCKED` / `READPAST`), increments `FencingToken`, sets `owner_id`, feeds bounded `Channel<OutboxMessage>`, renews leases (`RenewLeaseAsync`) | `IReadOnlyList<OutboxMessage>` (`Status = InFlight`) |
| **5. Broker Publication & Tracing** | `OutboxMessage`, `OutboxMessageMetadata`, `DispatchContext` | `OutboxPipeline`, `IOutboxMiddleware`, `IBrokerSelector`, `ITenantBrokerRouter`, `RetryDispatcherInterceptor`, `CircuitBreakerState`, `IBrokerPublisher` / `ITypedBrokerPublisher`, `OutboxW3CTracePropagator`, `OutboxCloudEventExtensions` | Injects W3C `traceparent`/`tracestate`, resolves tenant destination, executes middleware chain, publishes to RabbitMQ/Kafka/ASB/SQS/PubSub/NATS/Redis/Dapr/MassTransit/CloudEvents | `DispatchResult` (`Ok`, `FailAndRetry`, or `FailFatal`) |
| **6. Consumer Ingestion & Inbox** | `InboxEntry`, `messageId`, `consumerName`, `IInboxTransactionContext?` | `IInboxStore` (`PostgreSqlInboxStore`, `SqliteInboxStore`, `EntityFrameworkCoreInboxStore`, etc.), `IInboxConsumerFilter`, `IIdempotencyChecker`, `IdempotentEndpointFilter`, `IdempotentEventHandler<TEvent>`, `InboxIdempotencyFilter<T>` | Atomically executes `TryClaimAsync` (`InProgress` with `locked_until`); duplicates receive `AlreadyInProgress` (`InboxMessageInProgressException` / HTTP `409`) or `AlreadyCompleted` (skip) | `InboxClaimResult` + `bool` execution result |
| **7. Ack, Lease Recovery & Quarantine** | `DispatchResult`, `IReadOnlyList<OutboxMessage>`, `DeadLetterMessage`, `InboxDeadLetterEntry` | `IOutboxRepository` (`MarkAsDispatchedAsync`, `MarkAsFailedAsync`, `ReleaseInFlightAsync`, `ReclaimStaleMessagesAsync`), `IDeadLetterRepository`, `IInboxDeadLetterStore`, `IErrorSanitizer` | Deletes or marks `Dispatched (2)`, schedules exponential backoff (`Failed = 3`), releases claim, reclaims stale `InFlight` rows, or sanitizes & quarantines poison messages (`DeadLettered = 4`) | Durable `Dispatched` / `Failed` / `DeadLettered` state |
| **8. Retention, Replay & Archival** | `cutoff`, `batchSize`, `olderThan`, `ids` | `OutboxCleanupService`, `InboxCleanupBackgroundService`, `IOutboxRepository.PurgeDispatchedMessagesAsync`, `IInboxStore.PurgeExpiredEntriesAsync`, `IDeadLetterRepository.PurgeAsync`, `IInboxDeadLetterStore.ReplayAsync` / `ReplayBatchAsync` / `PurgeAsync` | Batched deletion of expired dispatched/completed records and atomic CTE replay of quarantined inbox DLQ entries | Reclaimed storage & re-queued inbox entries |

---

## 4. Runtime Sequence Diagram (`sequenceDiagram`)

```mermaid
sequenceDiagram
    participant App as "Application Handler"
    participant Outbox as "IOutbox (DefaultOutbox)"
    participant OutRepo as "IOutboxRepository"
    participant Disp as "OutboxDispatcherBackgroundService"
    participant Broker as "IBrokerPublisher"
    participant Cons as "Consumer / Endpoint"
    participant Inbox as "IInboxStore"

    App->>Outbox: "StoreAsync(event, tx.ToOutboxContext())"
    Outbox->>OutRepo: "InsertAsync(OutboxMessage, tx)"
    Note over App,OutRepo: "Single ACID Transaction Commit"
    Disp->>OutRepo: "FetchPendingAsync(batchSize)"
    OutRepo-->>Disp: "InFlight rows (FencingToken + 1)"
    Disp->>Broker: "PublishRawAsync(msg, metadata, context)"
    Broker-->>Disp: "DispatchResult.Ok()"
    Disp->>OutRepo: "MarkAsDispatchedAsync(messages)"
    Broker->>Cons: "Deliver message"
    Cons->>Inbox: "TryClaimAsync(InboxEntry, leaseDuration)"
    Inbox-->>Cons: "InboxClaimResult.Claimed"
    Cons->>Inbox: "CompleteAsync(messageId, consumerName)"
```

---

## 5. Lifecycle State Machine (`stateDiagram-v2`)

```mermaid
stateDiagram-v2
    [*] --> Pending : "StoreAsync / EnqueueAsync"
    Pending --> InFlight : "FetchPendingAsync (FencingToken + 1)"
    InFlight --> Dispatched : "MarkAsDispatchedAsync (DeleteOnDispatch=false)"
    InFlight --> [*] : "MarkAsDispatchedAsync (DeleteOnDispatch=true)"
    InFlight --> Pending : "ReleaseInFlightAsync or ReclaimStaleMessagesAsync"
    InFlight --> Failed : "MarkAsFailedAsync (retry_count + 1 < MaxRetryCount)"
    Failed --> InFlight : "FetchPendingAsync when deliver_at <= UtcNow"
    InFlight --> DeadLettered : "DispatchResult.FailFatal or retries >= MaxRetryCount"
    Failed --> DeadLettered : "ReclaimStaleMessagesAsync when retries >= MaxRetryCount"
    DeadLettered --> [*] : "IDeadLetterRepository.DeleteAsync / PurgeAsync"
```

---

## 6. Fault & Error Decision Tree (`flowchart TD`)

```mermaid
flowchart TD
    Publish["IBrokerPublisher.PublishRawAsync()"] --> Check{"DispatchResult State"}
    Check -->|"Ok()"| Ack["MarkAsDispatchedAsync()"]
    Check -->|"FailAndRetry(ex, incrementRetryCount)"| RetryCheck{"In-Process RetryPolicy.GetNextDelay()?"}
    RetryCheck -->|"Delay != null"| BackoffWait["Wait Jitter / Exponential Delay and Retry"]
    RetryCheck -->|"Null (Exhausted)"| DBRetryCheck{"retry_count + 1 >= MaxRetryCount?"}
    DBRetryCheck -->|"No"| MarkFailed["MarkAsFailedAsync(isDeadLetter: false) -> Failed (3)"]
    DBRetryCheck -->|"Yes"| Quarantine["Sanitize via IErrorSanitizer -> IDeadLetterRepository + DeadLettered (4)"]
    Check -->|"FailFatal(ex / reason)"| Quarantine
```
