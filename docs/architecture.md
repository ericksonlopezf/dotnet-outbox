<!-- Copyright © Erickson Lopez. MIT License. -->

# EricksonLopez.Outbox & EricksonLopez.Inbox Architecture Guide

This document defines the architectural topology, 44-package dependency graph, execution contracts, concurrency model, and fault trees for the `EricksonLopez.Outbox` and `EricksonLopez.Inbox` ecosystem (v4.0.0, pure `.NET 10 LTS`).

---

## 1. Clean Architecture System Layers (`flowchart TD`)

```mermaid
flowchart TD
    subgraph ClientApp["Client Application Layer"]
        Service["Application Service / Handler"]
        Domain["Domain Entities and Aggregates"]
    end

    subgraph CoreAbstractions["Core Abstractions and Compile-Time Contracts"]
        IOutbox["IOutbox / OutboxMessageBuilder&lt;TMessage&gt;"]
        IOutboxTx["IOutboxTransactionContext / DbTransactionContext"]
        IOutboxSerializer["IOutboxSerializer / NativeAotJsonSerializer"]
        Attrs["[OutboxMessage] / [InboxConsumer] / [IdempotentConsumer]"]
    end

    subgraph PersistenceLayer["Outbox and Inbox Persistence Layer"]
        OutboxRepo["IOutboxRepository (8 Storage Backends)"]
        DLQRepo["IDeadLetterRepository"]
        InboxStore["IInboxStore (8 Backends + InMemory)"]
        InboxDLQ["IInboxDeadLetterStore (PostgreSQL RLS + InMemory)"]
        DB[("Transactional Database")]
    end

    subgraph DispatcherLayer["Dispatcher and Processing Engine"]
        Poller["OutboxDispatcherBackgroundService / IPollerWakeup"]
        Channel["Bounded Channel&lt;OutboxMessage&gt;"]
        Pipeline["OutboxPipeline (IOutboxMiddleware)"]
    end

    subgraph TransportLayer["Transport and Broker Layer"]
        BrokerSel["IBrokerSelector / ITenantBrokerRouter"]
        Retry["RetryDispatcherInterceptor / CircuitBreakerState"]
        BrokerPub["IBrokerPublisher / ITypedBrokerPublisher"]
        Broker[("External Message Broker")]
    end

    subgraph ConsumerLayer["Consumer and Two-Phase Inbox Layer"]
        InboxFilter["IInboxConsumerFilter / IdempotentEndpointFilter"]
        EventHandler["IdempotentEventHandler&lt;TEvent&gt;"]
        ConsumerHandler["Consumer Handler"]
    end

    Service -->|"StoreAsync / Publish"| IOutbox
    Domain -.->|"Domain Events"| Service
    IOutbox -->|"Serialize"| IOutboxSerializer
    IOutbox -->|"InsertAsync in Tx"| OutboxRepo
    OutboxRepo -->|"Atomic Write"| DB

    Poller -->|"FetchPendingAsync (SKIP LOCKED)"| OutboxRepo
    Poller -->|"Write Batch"| Channel
    Channel -->|"Consume Parallel"| Pipeline
    Pipeline -->|"Select Route"| BrokerSel
    BrokerSel -->|"Wrap Policy"| Retry
    Retry -->|"PublishRawAsync"| BrokerPub
    BrokerPub -->|"Network Publish"| Broker
    BrokerPub -->|"DispatchResult"| Pipeline
    Pipeline -->|"MarkAsDispatchedAsync"| OutboxRepo
    Pipeline -->|"FailFatal / MaxRetryCount"| DLQRepo

    Broker -->|"Deliver Message"| ConsumerHandler
    ConsumerHandler -->|"ExecuteIdempotentlyAsync"| InboxFilter
    ConsumerHandler -->|"HandleAsync"| EventHandler
    InboxFilter -->|"TryClaimAsync / CompleteAsync"| InboxStore
    InboxFilter -->|"Quarantine Poison Msg"| InboxDLQ
```

---

## 2. 44-Package Dependency Topology (`flowchart TD`)

```mermaid
flowchart TD
    subgraph Tier0["Tier 0: Zero-Dependency Contracts"]
        OutboxAbstr["EricksonLopez.Outbox.Abstractions"]
        InboxAbstr["EricksonLopez.Inbox.Abstractions"]
    end

    subgraph Tier1["Tier 1: Core Engines and Tooling"]
        OutboxCore["EricksonLopez.Outbox"]
        InboxCore["EricksonLopez.Inbox"]
        Analyzers["EricksonLopez.Outbox.Analyzers (netstandard2.0)"]
        Generators["EricksonLopez.Outbox.SourceGenerators (netstandard2.0)"]
    end

    subgraph Tier2OutboxStorage["Tier 2: Outbox Storage (8 Packages)"]
        PgOutbox["Outbox.Storage.PostgreSql"]
        MsOutbox["Outbox.Storage.SqlServer"]
        MyOutbox["Outbox.Storage.MySql"]
        MaOutbox["Outbox.Storage.MariaDb"]
        OraOutbox["Outbox.Storage.Oracle"]
        SqOutbox["Outbox.Storage.Sqlite"]
        MgOutbox["Outbox.Storage.MongoDb"]
        EfOutbox["Outbox.EntityFrameworkCore"]
    end

    subgraph Tier2InboxStorage["Tier 2: Inbox Storage and Adapters (9 Packages)"]
        PgInbox["Inbox.PostgreSql"]
        MsInbox["Inbox.SqlServer"]
        MyInbox["Inbox.MySql"]
        MaInbox["Inbox.MariaDb"]
        OraInbox["Inbox.Oracle"]
        SqInbox["Inbox.Sqlite"]
        EfInbox["Inbox.EntityFrameworkCore"]
        AspInbox["Inbox.AspNetCore"]
        EvtInbox["Inbox.Events"]
    end

    subgraph Tier2Brokers["Tier 2: Brokers, Bridges, Serializers, Observability (19 Packages)"]
        Brokers["Brokers.{RabbitMQ,Kafka,AzureServiceBus,AzureEventHubs,AwsSqs,GooglePubSub,Nats,RedisStreams}"]
        Bridges["MassTransit / Mediator / MediatR / NServiceBus / Rebus / Brighter / Dapr / Events"]
        Observability["Outbox.Aspire / Outbox.OpenTelemetry"]
        Serializers["Serialization.MessagePack / Serialization.Protobuf"]
        Testing["Outbox.Testing"]
    end

    OutboxAbstr --> OutboxCore
    InboxAbstr --> InboxCore
    OutboxAbstr --> Tier2OutboxStorage
    OutboxCore --> Tier2OutboxStorage
    InboxAbstr --> Tier2InboxStorage
    InboxCore --> Tier2InboxStorage
    OutboxAbstr --> Tier2Brokers
    OutboxCore --> Tier2Brokers
    Generators -.->|"Emits UseGeneratedTypes()"| OutboxCore
    Analyzers -.->|"Enforces OUTBOX001-013"| OutboxCore
```

---

## 3. End-to-End Archetype III Flow (`flowchart LR`)

```mermaid
flowchart LR
    Entry["1. Command / Event Entry"] --> Serialize["2. AOT Serialization and Type Resolution"]
    Serialize --> Persist["3. Atomic DB Write (Outbox)"]
    Persist --> Poll["4. SKIP LOCKED Poll + Lease Fence"]
    Poll --> Publish["5. Pipeline + Broker + W3C Trace"]
    Publish --> Deduplicate["6. Two-Phase Inbox Claim / Complete"]
    Deduplicate --> Recovery["7. Ack, Lease Reclaim and DLQ"]
    Recovery --> Cleanup["8. Retention Purge and DLQ Replay"]
```

---

## 4. Runtime Sequence Interaction (`sequenceDiagram`)

```mermaid
sequenceDiagram
    participant Producer as "OrderService"
    participant Collector as "ScopedOutboxCollector / IOutbox"
    participant Repo as "IOutboxRepository"
    participant Worker as "OutboxDispatcherBackgroundService"
    participant Pub as "IBrokerPublisher"
    participant Filter as "IInboxConsumerFilter"
    participant Inbox as "IInboxStore"

    Producer->>Collector: "Enqueue() / StoreAsync(msg, tx)"
    Collector->>Repo: "InsertAsync() / InsertBatchAsync()"
    Producer->>Repo: "DbTransaction.CommitAsync()"
    Worker->>Repo: "FetchPendingAsync(batchSize)"
    Repo-->>Worker: "Claimed OutboxMessage list (FencingToken)"
    Worker->>Pub: "PublishRawAsync(message, metadata, context)"
    Pub-->>Worker: "DispatchResult.Ok()"
    Worker->>Repo: "MarkAsDispatchedAsync(messages)"
    Pub->>Filter: "Deliver event to consumer"
    Filter->>Inbox: "TryClaimAsync(entry, leaseDuration)"
    Inbox-->>Filter: "InboxClaimResult.Claimed"
    Filter->>Inbox: "CompleteAsync(messageId, consumerName)"
```

---

## 5. Outbox & Inbox Lifecycle State Machine (`stateDiagram-v2`)

```mermaid
stateDiagram-v2
    [*] --> Pending : "StoreAsync()"
    Pending --> InFlight : "FetchPendingAsync()"
    InFlight --> Dispatched : "MarkAsDispatchedAsync (DeleteOnDispatch=false)"
    InFlight --> [*] : "MarkAsDispatchedAsync (DeleteOnDispatch=true)"
    InFlight --> Pending : "ReleaseInFlightAsync / ReclaimStaleMessagesAsync"
    InFlight --> Failed : "MarkAsFailedAsync (isDeadLetter=false)"
    Failed --> InFlight : "FetchPendingAsync when deliver_at <= UtcNow"
    InFlight --> DeadLettered : "MarkAsFailedAsync (isDeadLetter=true)"
    DeadLettered --> [*] : "IDeadLetterRepository.PurgeAsync()"
```

---

## 6. Core Structural Contracts (`classDiagram`)

```mermaid
classDiagram
    class IOutbox {
        <<interface>>
        +StoreAsync(message, transaction, ct)
        +StoreAsync(messages, transaction, ct)
        +StoreAsync(message, transaction, metadata, deliverAt, ct)
    }
    class IOutboxRepository {
        <<interface>>
        +InsertAsync(record, transaction, ct)
        +InsertBatchAsync(records, transaction, ct)
        +FetchPendingAsync(batchSize, ct)
        +MarkAsDispatchedAsync(messages, ct)
        +MarkAsFailedAsync(messages, error, isDeadLetter, ct)
        +RenewLeaseAsync(messages, leaseExtension, ct)
        +ReleaseInFlightAsync(messages, deliverAt, ct)
        +ReclaimStaleMessagesAsync(staleTimeout, ct)
        +PurgeDispatchedMessagesAsync(cutoff, batchSize, ct)
    }
    class IInboxStore {
        <<interface>>
        +TryClaimAsync(entry, leaseDuration, transaction, ct)
        +CompleteAsync(messageId, consumerName, transaction, ct)
        +ReleaseAsync(messageId, consumerName, transaction, ct)
        +HasBeenProcessedAsync(messageId, consumerName, ct)
        +PurgeExpiredEntriesAsync(olderThan, ct)
    }
    class IBrokerPublisher {
        <<interface>>
        +BrokerSystemName string
        +PublishRawAsync(message, metadata, context)
    }
    class DefaultOutbox
    class InMemoryOutboxStore
    class PostgreSqlOutboxRepository
    class SqliteOutboxRepository
    class PostgreSqlInboxStore
    class SqliteInboxStore

    IOutbox <|.. DefaultOutbox
    IOutbox <|.. InMemoryOutboxStore
    IOutboxRepository <|.. PostgreSqlOutboxRepository
    IOutboxRepository <|.. SqliteOutboxRepository
    IInboxStore <|.. PostgreSqlInboxStore
    IInboxStore <|.. SqliteInboxStore
```

---

## 7. Error & Fault Handling Decision Tree (`flowchart TD`)

```mermaid
flowchart TD
    Result["DispatchResult from IBrokerPublisher"] --> Eval{"Evaluate State"}
    Eval -->|"Success = true"| Confirm["MarkAsDispatchedAsync()"]
    Eval -->|"ShouldRetry = true"| Policy{"RetryPolicy.GetNextDelay(attempt)?"}
    Policy -->|"TimeSpan returned"| RetryInProc["Wait Delay and Re-invoke Publisher"]
    Policy -->|"null (Exhausted)"| CheckMax{"retry_count + 1 >= MaxRetryCount?"}
    CheckMax -->|"false"| MarkFailed["MarkAsFailedAsync(isDeadLetter: false)"]
    CheckMax -->|"true"| DeadLetter["DefaultErrorSanitizer.Sanitize() -> IDeadLetterRepository + DeadLettered"]
    Eval -->|"Success = false and ShouldRetry = false"| DeadLetter
```

---

## 8. Distributed Systems Invariants & Native AOT Boundaries

| Invariant Axis | Transactional Outbox (`IOutbox`) | Two-Phase Idempotent Inbox (`IInboxStore`) |
|---|---|---|
| **(a) Preconditions** | Active uncommitted `IOutboxTransactionContext`; registered `[OutboxMessage]` alias & `JsonSerializerContext`; payload `<= MaxPayloadSizeInBytes`. | Non-empty `messageId` & `consumerName`; positive `leaseDuration` and retention period. |
| **(b) Consistency Boundary** | Atomic ACID persistence in the producer DB (`StoreAsync` in the same DB transaction as domain entities); external broker publish is **`at-least-once`**. | **Effectively-once** consumer execution per `(messageId, consumerName)` inside the Inbox store (`TryClaimAsync` -> `CompleteAsync`). |
| **(c) Failure Model** | Serialization/size/unregistered-type errors fail fast before commit; broker dispatch uses `DispatchResult` (`Ok`, `FailAndRetry`, `FailFatal` -> `DefaultErrorSanitizer` -> `IDeadLetterRepository`). | `InFlightConflict` prevents concurrent duplicate execution (`409 Conflict` in HTTP `Inbox.AspNetCore`); transient failures invoke `ReleaseAsync` so redelivery retries; poison payloads route to `IInboxDeadLetterStore`. |
| **(d) Temporal & Lease Semantics** | `DeliverAt` provides delayed visibility (`ADR-025`); in-flight batches are protected by monotonic `FencingToken`, `RenewLeaseAsync`, and `ReclaimStaleMessagesAsync` after `ReclaimTimeout`. | `TryClaimAsync` acquires a bounded `leaseDuration`; expired leases can be reclaimed on crash recovery; `InboxCleanupBackgroundService` purges expired `Completed` rows. |
| **(e) Safety & Liveness** | **Safety**: Row locking (`SKIP LOCKED` / `READPAST`) + `FencingToken` guard transitions. **Liveness**: `AdaptivePoller`, `IPollerWakeup`, and bounded `OutboxChannel` backpressure prevent starvation and unbounded heap growth. | **Safety**: Atomic DB uniqueness + lease fencing prevent concurrent duplicate side effects. **Liveness**: Bounded lease TTLs and `ReleaseAsync` prevent permanent deadlocks after worker crashes. |

> **Native AOT & Trimming Summary**: Across all **44** packages in `src/`, **26** runtime packages (`net10.0`) set `IsAotCompatible=true` and `EnableTrimAnalyzer=true` (Core Outbox, Standalone Inbox, `Events`, `Mediator`, `OpenTelemetry`, `Aspire`, `Testing`, `Inbox.AspNetCore`, PostgreSQL/MySQL/MariaDB/SQLite stores, and 7 broker publishers); **16** adapter/driver packages (`SqlServer`, `Oracle`, `MongoDb`, `EntityFrameworkCore`, `GooglePubSub`, `Protobuf`, `MessagePack`, `MediatR`, `MassTransit`, `NServiceBus`, `Rebus`, `Brighter`, `Dapr`) explicitly declare `IsAotCompatible=false` due to upstream reflection; and **2** Roslyn tooling packages (`Analyzers`, `SourceGenerators`) target `netstandard2.0`.
