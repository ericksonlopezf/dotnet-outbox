<!-- Copyright © Erickson Lopez. MIT License. -->

# Architectural Boundary Specification: EricksonLopez.Outbox.Abstractions & EricksonLopez.Inbox.Abstractions (v5.0.0)

## 1. Purpose
`EricksonLopez.Outbox.Abstractions` defines the pure producer contracts, persistence SPI (`OutboxMessage`, `DeadLetterMessage`, `IOutboxRepository`, `IDeadLetterRepository`), transaction context wrappers, and serialization contracts for the Transactional Outbox pattern in .NET applications, enabling atomic transactional enqueue (`G-01`), Kleppmann-fenced lease mutations (`G-04`), and at-least-once message publication (`G-06`).

Consumer-side two-phase idempotency (`G-10`/`G-11`) is physically separated into the `EricksonLopez.Inbox.*` package family (`ADR-022`), eliminating cross-concern coupling between Outbox storage engines and Inbox deduplication stores.

## 2. Owns (`EricksonLopez.Outbox.Abstractions`)
- Producer contracts: `IOutbox`, `IOutboxCollector`, `OutboxExtensions`.
- Core persistence entities & SPI: `OutboxMessage` (with monotonic `FencingToken`), `DeadLetterMessage`, `IOutboxRepository` (mandatory methods including `RenewLeaseAsync`, `ReleaseInFlightAsync`, `GetMessageAsync`, `PurgeDispatchedMessagesAsync`), `IDeadLetterRepository`, `OutboxRepositoryExtensions`.
- Metadata & multi-tenant context: `OutboxMessageStatus` (`0..4`), `OutboxMessageMetadata`, `MetadataEntry`, `OutboxDispatchTenantContext`, `IOutboxDispatchContextAccessor`.
- Compile-time contract attributes: `OutboxMessageAttribute`.
- Transaction context contracts: `IOutboxTransactionContext`, `IOutboxTransactionContext<TConnection, TTransaction>`, `IRelationalOutboxTransactionContext`, `DbTransactionContext`, `IOutboxTransactionContextAccessor`, `IOutboxPreCommitFlusher`, `OutboxTransactionContextExtensions`.
- Serialization contracts: `IOutboxSerializer`.

## 3. Does Not Own
- Consumer Inbox contracts (`IInboxStore`, `InboxClaimResult`, `InboxEntryStatus`, `IInboxTransactionContext`, `InboxConsumerAttribute`, `IdempotentConsumerAttribute`) — owned exclusively by `EricksonLopez.Inbox.Abstractions`.
- Background processing engine, resilience pipeline, or channel dispatcher (`EricksonLopez.Outbox`).
- Concrete database persistence (`EricksonLopez.Outbox.Storage.*`, `EricksonLopez.Inbox.*`).
- Concrete broker publishing (`EricksonLopez.Outbox.Brokers.*`).
- Developer test doubles (`EricksonLopez.Outbox.Testing`).

## 4. Allowed Dependencies
- **`EricksonLopez.Outbox.Abstractions`**: **.NET BCL only** (including `System.Data.Common` in BCL) — **zero** external NuGet dependencies.
- **`EricksonLopez.Inbox.Abstractions`**: `EricksonLopez.Idempotency.Abstractions` + .NET BCL (`System.Data.Common`).

## 5. Forbidden Dependencies
- Database driver SDKs (`Npgsql`, `Microsoft.Data.SqlClient`, `MySqlConnector`, `Oracle.ManagedDataAccess.Core`, `MongoDB.Driver`).
- Broker SDKs (`RabbitMQ.Client`, `Confluent.Kafka`, `AWSSDK.SQS`, `Azure.Messaging.ServiceBus`).
- `Microsoft.AspNetCore.*`.

## 6. Who Can Depend On It
- `EricksonLopez.Outbox` (core dispatcher engine).
- `EricksonLopez.Outbox.Testing` (developer test doubles).
- `EricksonLopez.Outbox.Storage.*` and `EricksonLopez.Outbox.EntityFrameworkCore` (storage provider adapters — zero dependency on `EricksonLopez.Inbox.*`).
- Application and Domain services publishing outbox messages.

## 7. Public API Rules
- Core producer contracts (`IOutbox`, `IOutboxTransactionContext`) remain storage-agnostic; relational ADO.NET integration is isolated to BCL `System.Data.Common` (`DbConnection`, `DbTransaction`) via `IRelationalOutboxTransactionContext` and `DbTransactionContext` without referencing vendor-specific ADO.NET drivers.
- Zero `[Obsolete]` attributes and zero silent Default Interface Methods on `IOutboxRepository`.

## 8. AOT Expectations
- `IsAotCompatible=true`.

## 9. Trimming Expectations
- `IsTrimmable=true`.

## 10. Provider Isolation
- 100% database- and broker-agnostic.

## 11. Testing Isolation
- Developer test doubles and fluent assertions (`InMemoryOutboxStore`, `FakeOutboxRepository`, `FakeDeadLetterRepository`, `FakeBrokerPublisher`, `FakeOutboxDispatcher`, `OutboxTesterImpl`, `TestingOutboxExtensions`) ship in the dedicated `EricksonLopez.Outbox.Testing` NuGet package, keeping `EricksonLopez.Outbox.dll` 100% free of test harnesses.
