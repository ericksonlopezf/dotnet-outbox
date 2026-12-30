<!-- Copyright © Erickson Lopez. MIT License. -->

# Migration Guide: v3.0.0 to v4.0.0

This guide describes all breaking changes between `EricksonLopez.Outbox` / `EricksonLopez.Inbox` **v3.0.0** and **v4.0.0**, along with concrete before/after migration steps.

---

## 1. Pure `.NET 10 LTS` (`net10.0`) Runtime Floor (`BC-020`)

- **Change**: Dropped `net8.0` and `net9.0` multi-targeting across all 42 runtime, storage, broker, bridge, and testing packages. All runtime packages now target `net10.0` exclusively, while `EricksonLopez.Outbox.Analyzers` and `EricksonLopez.Outbox.SourceGenerators` continue targeting `netstandard2.0` for IDE and compiler host compatibility. `EricksonLopez.Outbox.EntityFrameworkCore` upgraded EF Core dependencies from `9.0.18` to `10.0.12`.
- **Action**: Target `net10.0` in consuming applications and upgrade Entity Framework Core dependencies to `10.0.12` when using `EricksonLopez.Outbox.EntityFrameworkCore` or `EricksonLopez.Inbox.EntityFrameworkCore`.

---

## 2. Persistence SPIs Promoted to `EricksonLopez.Outbox.Abstractions` (`BC-021`, `BC-022`)

- **Change**:
  - `SingleOutboxMessageList` moved to `EricksonLopez.Outbox.Abstractions` and changed visibility from `public` to `internal` (`BC-021`).
  - `OutboxMessage` (now including `long FencingToken` and `string? CompanyId`), `DeadLetterMessage`, `IOutboxRepository`, `IDeadLetterRepository`, and `OutboxRepositoryExtensions` moved from `EricksonLopez.Outbox` to `EricksonLopez.Outbox.Abstractions` without `[TypeForwardedTo]`. Default interface methods on `IOutboxRepository` (`GetMessageAsync`, `ReleaseInFlightAsync`, `RenewLeaseAsync`, `PurgeDispatchedMessagesAsync`) were removed (`BC-022`).
- **Action**:
  - Reference `EricksonLopez.Outbox.Abstractions` for custom storage adapters and recompile downstream binaries.
  - Program against `IReadOnlyList<OutboxMessage>` or `ReadOnlyMemory<OutboxMessage>` rather than `SingleOutboxMessageList`.
  - Explicitly implement all 11 methods on custom `IOutboxRepository` implementations.

---

## 3. Test Doubles Extracted to `EricksonLopez.Outbox.Testing` (`BC-023`)

- **Change**: Moved `InMemoryOutboxStore`, `InMemoryOutboxStoreRepository`, `FakeOutboxRepository`, `FakeDeadLetterRepository`, `FakeBrokerPublisher`, `FakeOutboxDispatcher`, `IOutboxTester`, `OutboxTesterImpl`, `IOutboxAssertion<T>`, `IFakeBrokerAssertion`, `PublishedRawMessage`, and `TestingOutboxExtensions` from `EricksonLopez.Outbox` into the dedicated `EricksonLopez.Outbox.Testing` package (and removed `FakeIdempotencyRepository` / `FakeInboxIdempotencyChecker`).
- **Action**: Add `EricksonLopez.Outbox.Testing` to test projects (`tests/`) and import `using EricksonLopez.Outbox.Testing;`.

---

## 4. Physical Separation of `EricksonLopez.Inbox.*` & Two-Phase `IInboxStore` (`BC-024`, `BC-025`)

- **Change**:
  - Retired `EricksonLopez.Outbox.Inbox`, `EricksonLopez.Outbox.Inbox.AspNetCore`, and `EricksonLopez.Outbox.Inbox.Events`, and removed coupled idempotency types (`IIdempotencyRepository`, `IdempotencyRecord`, `OutboxInboxOptions`, `IInboxIdempotencyChecker`, `InboxIdempotencyChecker`, `InboxCleanupService`, `AddOutboxInbox(...)`, EF Core `IdempotencyRecordEntity` / `EntityFrameworkCoreIdempotencyRepository<T>`, and `*IdempotencyRepository` across all 6 relational storage packages). Relocated `[InboxConsumer]` and `[IdempotentConsumer]` to namespace `EricksonLopez.Inbox` in `EricksonLopez.Inbox.Abstractions` (`BC-024`).
  - Replaced single-step `IInboxStore.TryRecordAsync` with atomic two-phase `TryClaimAsync` (returning `InboxClaimResult` — `Claimed`, `AlreadyInProgress`, `AlreadyCompleted` — with `locked_until` lease expiration and optional `IInboxTransactionContext`), `CompleteAsync`, and `ReleaseAsync`. Changed `PurgeExpiredEntriesAsync` return type to `ValueTask<int>`, added `Status` and `LockedUntil` to `IInboxEntry`/`InboxEntry`, and added `IInboxTransactionContext? transaction = null` to `IInboxConsumerFilter` and `IIdempotencyChecker.ExecuteIdempotentlyAsync` (`BC-025`).
  - Introduced `EricksonLopez.Inbox.AspNetCore`, `EricksonLopez.Inbox.Events`, and engine-specific stores `EricksonLopez.Inbox.{PostgreSql,SqlServer,MySql,MariaDb,Oracle,Sqlite,EntityFrameworkCore}`.
- **Action**:
  - Replace `EricksonLopez.Outbox.Inbox*` package references with the corresponding `EricksonLopez.Inbox.*` packages and update `using EricksonLopez.Outbox.Contracts;` to `using EricksonLopez.Inbox;` for consumer attributes.
  - Update consumer filters to handle `InboxMessageInProgressException` (broker NACK/requeue; HTTP `409 Conflict` in ASP.NET Core).

---

## 5. Core Cleanup, `FencingToken` & SQL DDL Hardening (`BC-026` .. `BC-031`, `BC-035`)

- **BC-026 (Core Dependency & Orphan Removal)**: Removed the unused `EricksonLopez.Result` dependency and orphaned public types (`Lease`, `Lock`, `Publisher`, `FailedMessage`, `InboxMessage`, `ITenantConnectionResolver`) from `EricksonLopez.Outbox`.
- **BC-027 (Monotonic `FencingToken` & SQL DDL Updates)**: Added `long FencingToken` and `string? CompanyId` on `OutboxMessage` and `OutboxMessageEntity`. PostgreSQL and SQL Server `Outbox_DDL.sql` add `fencing_token BIGINT NOT NULL DEFAULT 0` (plus `[FencingToken] BIGINT` on `[outbox].[MessageKeysType]`), rename `dead_letters` to `messages_dead_letters`, drop the `outbox.idempotency` table, and switch SQL Server `payload`/`headers_json` columns to `VARBINARY(MAX)`. Standalone Inbox stores default to `inbox_messages`.
- **BC-028 (SQL Identifier Validation)**: `SchemaName`, `TableName`, and storage column/function options must strictly match `^[a-zA-Z0-9_]+$` across all relational Outbox, DeadLetter, and Inbox repository/store constructors and EF Core `MapInboxEntries`.
- **BC-029 (Single-Use `OutboxMessageBuilder<T>`)**: Calling `StoreAsync()` more than once on the same builder throws `ObjectDisposedException`.
- **BC-030 (Mandatory `DbTransaction` on PostgreSQL `InsertBulkAsync`)**: Passing `null` or a transaction context without an active `DbTransaction` to the transactional `InsertBulkAsync(records, transaction, ct)` overload throws `ArgumentNullException` or `InvalidOperationException`.
- **BC-031 (Poison-Pill State Transition)**: `ReclaimStaleMessagesAsync` across all 8 Outbox storage backends transitions stale records to `DeadLettered` (`state = 4`) when `retry_count + 1 >= MaxRetryCount`.
- **BC-035 (`DefaultErrorSanitizer` JSON Secret Redaction)**: `IErrorSanitizer` adds `string Sanitize(string text) => text;` (default interface method), and `DefaultErrorSanitizer` masks sensitive JSON fields (`password`, `token`, `apiKey`, `clientSecret`, `cardNumber`, `cvv`, `ssn`, etc.) prior to dead-letter fallback logging.

---

## 6. Native AOT Flags, Analyzers, Constructors & Upstream Upgrades (`BC-032` .. `BC-034`, `BC-036`, `BC-037`)

- **BC-032 (Truthful Native AOT Metadata)**: Set `<IsAotCompatible>false</IsAotCompatible>` (and `<EnableTrimAnalyzer>false</EnableTrimAnalyzer>`, plus `<IsTrimmable>false</IsTrimmable>` on `SqlServer`, `GooglePubSub`, and `MessagePack`) across all `16` reflection- or third-party-driver-dependent runtime packages (`Outbox.EntityFrameworkCore`, `Inbox.EntityFrameworkCore`, `Outbox.Storage.{MongoDb,Oracle,SqlServer}`, `Inbox.{Oracle,SqlServer}`, `Brokers.GooglePubSub`, `Serialization.{MessagePack,Protobuf}`, `Brighter`, `Dapr`, `MassTransit`, `MediatR`, `NServiceBus`, and `Rebus`). Use the `26` Native AOT-compatible `net10.0` providers (`Outbox`, `Outbox.Abstractions`, `Inbox`, `Inbox.Abstractions`, `Inbox.{AspNetCore,Events}`, `PostgreSql`, `MySql`, `MariaDb`, `Sqlite`, `RabbitMQ`, `Kafka`, `AzureServiceBus`, `AzureEventHubs`, `AwsSqs`, `Nats`, `RedisStreams`, `Outbox.{Events,Mediator,OpenTelemetry,Aspire,Testing}`) under `<PublishAot>true</PublishAot>`.
- **BC-033 (`analyzers/dotnet/cs` Bundling & `OUTBOX001`–`OUTBOX013`)**: `EricksonLopez.Outbox.Analyzers` and `EricksonLopez.Outbox.SourceGenerators` now pack under `analyzers/dotnet/cs/`, enforcing `OUTBOX001`–`OUTBOX013` diagnostics at compile time under `TreatWarningsAsErrors=true`.
- **BC-034 (Binary-Breaking Constructor Extensions)**: Recompile precompiled assemblies invoking constructors on `DispatchContext`, `OutboxPublishBehavior`, `OutboxOutgoingStep`, `OutboxMessageProducer`, `OutboxNotificationHandler<T>`, `OutboxNotificationPublisher`, `MongoDbOutboxRepository`, and `SqliteOutboxRepository`, which gained trailing optional parameters.
- **BC-036 (Upstream `MAJOR` Dependencies)**: Upgraded `EricksonLopez.Idempotency.Abstractions` to `3.0.0`, `EricksonLopez.Mediator` to `3.0.0`, `EricksonLopez.Events.Contracts` to `3.0.0`, and added `EricksonLopez.Events.CloudEvents` `3.0.0`.
- **BC-037 (`TransactionRequiredAnalyzer` Sealed)**: Sealed `EricksonLopez.Outbox.Analyzers.TransactionRequiredAnalyzer`; remove any custom subclass inheritance.
