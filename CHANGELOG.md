# Changelog

All notable changes to `EricksonLopez.Outbox` and `EricksonLopez.Inbox` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [4.0.0] - 2026-12-29
### Breaking Changes

- **BC-020: Consolidation onto Pure `.NET 10 LTS` (`net10.0`) Runtime Floor and EF Core `10.0.12` Upgrade**
  - **Component**: All 42 runtime, storage, broker, bridge, and testing `.csproj` files (`src/EricksonLopez.Outbox/EricksonLopez.Outbox.csproj`, `Directory.Packages.props`)
  - **Previous State**: All 34 runtime, storage, broker, and bridge packages multi-targeted `net8.0;net9.0;net10.0`, and `EricksonLopez.Outbox.EntityFrameworkCore` referenced `Microsoft.EntityFrameworkCore` `9.0.18`.
  - **Current State**: All 42 runtime, storage, broker, bridge, and testing packages target `net10.0` exclusively (`net8.0` and `net9.0` removed), and EF Core integrations require `Microsoft.EntityFrameworkCore` `10.0.12` (`EricksonLopez.Outbox.Analyzers` and `EricksonLopez.Outbox.SourceGenerators` retain `netstandard2.0`).
  - **Impact**: Applications targeting `net8.0` or `net9.0` or pinned to EF Core `9.x` fail NuGet restore (`NU1202`) when upgrading to `4.0.0`.
  - **Migration**: Upgrade consumer target frameworks to `net10.0` and align Entity Framework Core dependencies to `10.0.12`.
    ```xml
    <!-- Before -->
    <TargetFramework>net8.0</TargetFramework>
    <PackageReference Include="Microsoft.EntityFrameworkCore" Version="9.0.18" />

    <!-- After -->
    <TargetFramework>net10.0</TargetFramework>
    <PackageReference Include="Microsoft.EntityFrameworkCore" Version="10.0.12" />
    ```

- **BC-021: `SingleOutboxMessageList` Visibility Changed from `public` to `internal`**
  - **Component**: `SingleOutboxMessageList` (`src/EricksonLopez.Outbox.Abstractions/Persistence/SingleOutboxMessageList.cs`)
  - **Previous State**: `SingleOutboxMessageList` was exposed as a `public readonly struct` in `EricksonLopez.Outbox`.
  - **Current State**: Moved to `EricksonLopez.Outbox.Abstractions` and changed visibility to `internal readonly struct`.
  - **Impact**: External assemblies referencing `SingleOutboxMessageList` directly fail to compile (`CS0122`) or fail at runtime (`TypeAccessException`).
  - **Migration**: Program against `IReadOnlyList<OutboxMessage>`, arrays, or `ReadOnlyMemory<OutboxMessage>` rather than `SingleOutboxMessageList`.
    ```csharp
    // Before
    using System.Threading;
    using EricksonLopez.Outbox.Persistence;

    var single = new SingleOutboxMessageList(message);
    await repository.MarkAsDispatchedAsync(single, CancellationToken.None);

    // After
    using System.Threading;
    using EricksonLopez.Outbox;
    using EricksonLopez.Outbox.Persistence;

    await repository.MarkAsDispatchedAsync(new[] { message }, CancellationToken.None);
    ```

- **BC-022: Promotion of Persistence SPIs to `EricksonLopez.Outbox.Abstractions` and Removal of `IOutboxRepository` Default Interface Methods**
  - **Component**: `IOutboxRepository`, `IDeadLetterRepository`, `OutboxRepositoryExtensions`, `OutboxMessage`, `DeadLetterMessage` (`src/EricksonLopez.Outbox.Abstractions/Persistence/IOutboxRepository.cs`)
  - **Previous State**: `OutboxMessage`, `DeadLetterMessage`, `IOutboxRepository`, `IDeadLetterRepository`, and `OutboxRepositoryExtensions` resided in `EricksonLopez.Outbox.dll`, and `IOutboxRepository` declared default interface methods (DIMs) for `GetMessageAsync`, `ReleaseInFlightAsync`, `RenewLeaseAsync`, and `PurgeDispatchedMessagesAsync`.
  - **Current State**: All five types are relocated to `EricksonLopez.Outbox.Abstractions.dll` without `[TypeForwardedTo]` in `EricksonLopez.Outbox.dll`, and all DIMs on `IOutboxRepository` are removed, making all 11 interface members mandatory.
  - **Impact**: Precompiled assemblies fail with `TypeLoadException` until recompiled against `EricksonLopez.Outbox.Abstractions` `4.0.0`, and custom `IOutboxRepository` implementations omitting any of the four previously defaulted methods fail compilation (`CS0535`).
  - **Migration**: Reference `EricksonLopez.Outbox.Abstractions` for persistence contracts and explicitly implement `GetMessageAsync`, `ReleaseInFlightAsync`, `RenewLeaseAsync`, and `PurgeDispatchedMessagesAsync`.
    ```csharp
    // Before
    using EricksonLopez.Outbox.Persistence;

    public sealed class CustomOutboxRepository : IOutboxRepository
    {
        // Relied on default interface methods for RenewLeaseAsync, ReleaseInFlightAsync, GetMessageAsync, PurgeDispatchedMessagesAsync
    }

    // After
    using System;
    using System.Collections.Generic;
    using System.Threading;
    using System.Threading.Tasks;
    using EricksonLopez.Outbox;
    using EricksonLopez.Outbox.Persistence;

    public sealed class CustomOutboxRepository : IOutboxRepository
    {
        public ValueTask<int> RenewLeaseAsync(IReadOnlyList<OutboxMessage> messages, TimeSpan leaseExtension, CancellationToken ct = default) => ValueTask.FromResult(0);
        public ValueTask ReleaseInFlightAsync(IReadOnlyList<OutboxMessage> messages, DateTimeOffset? deliverAt = null, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask<OutboxMessage?> GetMessageAsync(Guid id, CancellationToken ct = default) => ValueTask.FromResult<OutboxMessage?>(null);
        public ValueTask<OutboxMessage?> GetMessageAsync(Guid id, DateTimeOffset? createdAtHint, CancellationToken ct = default) => ValueTask.FromResult<OutboxMessage?>(null);
        public ValueTask<int> PurgeDispatchedMessagesAsync(DateTimeOffset cutoff, int batchSize = 1000, CancellationToken ct = default) => ValueTask.FromResult(0);
        // Plus InsertAsync, InsertBatchAsync, FetchPendingAsync, MarkAsDispatchedAsync, MarkAsFailedAsync, ReclaimStaleMessagesAsync, GetPendingCountAsync
    }
    ```

- **BC-023: Extraction of Test Doubles from `EricksonLopez.Outbox` into `EricksonLopez.Outbox.Testing`**
  - **Component**: `EricksonLopez.Outbox.Testing` (`src/EricksonLopez.Outbox.Testing/EricksonLopez.Outbox.Testing.csproj`)
  - **Previous State**: 14 test double types (`InMemoryOutboxStore`, `InMemoryOutboxStoreRepository`, `FakeOutboxRepository`, `FakeDeadLetterRepository`, `FakeBrokerPublisher`, `FakeOutboxDispatcher`, `IOutboxTester`, `OutboxTesterImpl`, `IOutboxAssertion<T>`, `IFakeBrokerAssertion`, `PublishedRawMessage`, `TestingOutboxExtensions`, `FakeIdempotencyRepository`, `FakeInboxIdempotencyChecker`) were embedded inside `EricksonLopez.Outbox.dll`.
  - **Current State**: The 12 Outbox test double types are extracted into the standalone `EricksonLopez.Outbox.Testing` package, while `FakeIdempotencyRepository` and `FakeInboxIdempotencyChecker` are removed in favor of `InMemoryInboxStore` in `EricksonLopez.Inbox`.
  - **Impact**: Test suites referencing Outbox test doubles solely via `EricksonLopez.Outbox` fail to compile (`CS0234`/`CS0246`) or fail at runtime (`TypeLoadException`).
  - **Migration**: Add a package reference to `EricksonLopez.Outbox.Testing` in test projects and import `using EricksonLopez.Outbox.Testing;`.
    ```csharp
    // Before (only EricksonLopez.Outbox referenced)
    using EricksonLopez.Outbox.Testing;

    var store = new InMemoryOutboxStore();

    // After (with PackageReference Include="EricksonLopez.Outbox.Testing")
    using EricksonLopez.Outbox.Testing;

    var store = new InMemoryOutboxStore();
    ```

- **BC-024: Retirement of `EricksonLopez.Outbox.Inbox*` Packages and Removal of Coupled Inbox Types from Outbox**
  - **Component**: `EricksonLopez.Outbox.Inbox*`, `EricksonLopez.Inbox.Abstractions` (`src/EricksonLopez.Inbox.Abstractions/Contracts/InboxConsumerAttribute.cs`, `src/EricksonLopez.Outbox/Hosting/OutboxServiceCollectionExtensions.cs`)
  - **Previous State**: `EricksonLopez.Outbox.Inbox`, `EricksonLopez.Outbox.Inbox.AspNetCore`, and `EricksonLopez.Outbox.Inbox.Events` were published alongside `IIdempotencyRepository`, `IdempotencyRecord`, `OutboxInboxOptions`, `IInboxIdempotencyChecker`, `InboxIdempotencyChecker`, `InboxCleanupService`, `AddOutboxInbox(...)`, `[InboxConsumer]` / `[IdempotentConsumer]` in `EricksonLopez.Outbox.Contracts`, EF Core `IdempotencyRecordEntity` / `EntityFrameworkCoreIdempotencyRepository<T>`, and `*IdempotencyRepository` across all 6 SQL storage packages.
  - **Current State**: All three `EricksonLopez.Outbox.Inbox*` packages and all coupled Outbox-side idempotency contracts/implementations are deleted and superseded by the standalone `EricksonLopez.Inbox.*` package family (`EricksonLopez.Inbox`, `EricksonLopez.Inbox.Abstractions`, `EricksonLopez.Inbox.AspNetCore`, `EricksonLopez.Inbox.Events`, and 7 engine-specific `EricksonLopez.Inbox.*` stores), with `[InboxConsumer]` / `[IdempotentConsumer]` moved to namespace `EricksonLopez.Inbox`.
  - **Impact**: Projects referencing `EricksonLopez.Outbox.Inbox*`, `IIdempotencyRepository`, `AddOutboxInbox`, or `using EricksonLopez.Outbox.Contracts;` for consumer attributes fail package restore or compilation (`CS0246`, `CS1061`).
  - **Migration**: Migrate package references to `EricksonLopez.Inbox.*`, replace `IIdempotencyRepository` / `IInboxIdempotencyChecker` with `IInboxStore` / `IIdempotencyChecker`, and update attribute namespaces to `EricksonLopez.Inbox`.
    ```csharp
    // Before
    using EricksonLopez.Outbox.Contracts;
    using EricksonLopez.Outbox.Hosting;

    builder.Services.AddOutboxInbox();

    [InboxConsumer("order.created.v1")]
    public sealed class OrderHandler;

    // After
    using EricksonLopez.Inbox;
    using EricksonLopez.Inbox.PostgreSql;

    builder.Services.AddInbox();
    builder.Services.AddPostgreSqlInbox();

    [InboxConsumer("order.created.v1")]
    public sealed class OrderHandler;
    ```

- **BC-025: Two-Phase Lease-Fenced Redesign of `IInboxStore`, `IInboxEntry`, `InboxEntry`, `IInboxConsumerFilter`, and `IIdempotencyChecker`**
  - **Component**: `IInboxStore`, `IInboxEntry`, `InboxEntry`, `IInboxConsumerFilter`, `IIdempotencyChecker` (`src/EricksonLopez.Inbox.Abstractions/IInboxStore.cs`)
  - **Previous State**: `IInboxStore` exposed single-step `ValueTask<bool> TryRecordAsync(IInboxEntry, CancellationToken)` and `ValueTask PurgeExpiredEntriesAsync(...)`; `InboxEntry` had a 3-parameter constructor `(MessageId, ConsumerName, ProcessedAt)`; `IInboxConsumerFilter` and `IIdempotencyChecker` `ExecuteIdempotentlyAsync` took 4 parameters without `IInboxTransactionContext`.
  - **Current State**: `TryRecordAsync` is replaced by `TryClaimAsync` (returning `InboxClaimResult`), `CompleteAsync`, and `ReleaseAsync`; `PurgeExpiredEntriesAsync` returns `ValueTask<int>`; `IInboxEntry`/`InboxEntry` add `InboxEntryStatus Status` and `DateTimeOffset? LockedUntil`; `IInboxConsumerFilter` and `IIdempotencyChecker.ExecuteIdempotentlyAsync` add `IInboxTransactionContext? transaction = null` and throw `InboxMessageInProgressException` on active lease contention.
  - **Impact**: Custom `IInboxStore`, `IInboxEntry`, `IInboxConsumerFilter`, or `IIdempotencyChecker` implementations and positional `InboxEntry` deconstructions fail to compile (`CS0535`, `CS1501`, `CS7036`), and in-flight duplicate deliveries throw `InboxMessageInProgressException` (HTTP `409 Conflict` in ASP.NET Core).
  - **Migration**: Implement the two-phase `TryClaimAsync` / `CompleteAsync` / `ReleaseAsync` protocol and handle `InboxMessageInProgressException` for broker NACK/requeue.
    ```csharp
    // Before
    using System.Threading;
    using EricksonLopez.Inbox;

    var entry = new InboxEntry(msgId, "billing", now);
    bool recorded = await store.TryRecordAsync(entry, ct);

    // After
    using System;
    using System.Threading;
    using EricksonLopez.Inbox;

    var entry = new InboxEntry(msgId, "billing", now, InboxEntryStatus.InProgress, now.AddMinutes(5));
    InboxClaimResult claim = await store.TryClaimAsync(entry, TimeSpan.FromMinutes(5), transaction: null, ct);
    if (claim == InboxClaimResult.Claimed)
    {
        await store.CompleteAsync(msgId, "billing", transaction: null, ct);
    }
    ```

- **BC-026: Removal of `EricksonLopez.Result` Dependency and Orphaned Core Types from `EricksonLopez.Outbox`**
  - **Component**: `EricksonLopez.Outbox` (`src/EricksonLopez.Outbox/EricksonLopez.Outbox.csproj`)
  - **Previous State**: `EricksonLopez.Outbox` depended on `EricksonLopez.Result` `3.0.0` and exported unused public types `Lease`, `Lock`, `Publisher`, `FailedMessage`, `InboxMessage`, and `ITenantConnectionResolver`.
  - **Current State**: The `EricksonLopez.Result` `<PackageReference>` and all six orphaned types are deleted from `EricksonLopez.Outbox`.
  - **Impact**: Consumers relying transitively on `EricksonLopez.Result` via `EricksonLopez.Outbox` or referencing any of the six removed types fail compilation (`CS0246`).
  - **Migration**: Reference `EricksonLopez.Result` explicitly if used by application code, and replace `FailedMessage` / `InboxMessage` with `DeadLetterMessage` (`EricksonLopez.Outbox`) and `InboxEntry` (`EricksonLopez.Inbox`).
    ```csharp
    // Before
    using EricksonLopez.Outbox;

    FailedMessage legacyFailed = default;

    // After
    using EricksonLopez.Outbox;

    DeadLetterMessage dlq = DeadLetterMessage.FromOutboxMessage(outboxMessage, outboxMessage.RetryCount, "Fatal failure");
    ```

- **BC-027: Monotonic Kleppmann `FencingToken` (`fencing_token BIGINT`), Outbox DDL Standardization, and Binary Payload Columns**
  - **Component**: `Outbox_DDL.sql` (`src/EricksonLopez.Outbox.Storage.PostgreSql/Scripts/Outbox_DDL.sql`, `src/EricksonLopez.Outbox.Storage.SqlServer/Scripts/Outbox_DDL.sql`), `OutboxMessage` (`src/EricksonLopez.Outbox.Abstractions/OutboxMessage.cs`), `OutboxMessageEntity`
  - **Previous State**: `OutboxMessage` lacked `FencingToken` and `CompanyId`; PostgreSQL and SQL Server `Outbox_DDL.sql` named the DLQ table `dead_letters`, included an `outbox.idempotency` table, omitted `fencing_token`, and SQL Server stored `payload` and `headers_json` as `NVARCHAR(MAX)`.
  - **Current State**: `OutboxMessage` adds `long FencingToken` and `string? CompanyId`; PostgreSQL and SQL Server `Outbox_DDL.sql` add `fencing_token BIGINT NOT NULL DEFAULT 0` (plus `[FencingToken] BIGINT` on `[outbox].[MessageKeysType]`), rename `dead_letters` to `messages_dead_letters`, drop `outbox.idempotency`, and store SQL Server `payload` / `headers_json` as `VARBINARY(MAX)`.
  - **Impact**: Existing databases deployed under `3.0.0` schemas fail SQL queries on `fencing_token` or `messages_dead_letters` until schema migrations run.
  - **Migration**: Apply the `4.0.0` DDL alterations (`ADD fencing_token BIGINT NOT NULL DEFAULT 0`, rename `dead_letters` to `messages_dead_letters`, and migrate SQL Server `payload`/`headers_json` and `MessageKeysType`) before deploying `4.0.0` workers.
    ```sql
    -- Before (v3.0.0 PostgreSQL)
    -- Table outbox.dead_letters; no fencing_token column on outbox.messages

    -- After (v4.0.0 PostgreSQL)
    ALTER TABLE outbox.messages ADD COLUMN IF NOT EXISTS fencing_token BIGINT NOT NULL DEFAULT 0;
    ALTER TABLE IF EXISTS outbox.dead_letters RENAME TO messages_dead_letters;
    ```

- **BC-028: Strict Alphanumeric SQL Identifier Validation Across All Relational Repositories and Stores**
  - **Component**: Relational Outbox, DeadLetter, and Inbox repository/store constructors (`src/EricksonLopez.Outbox.Storage.PostgreSql/PostgreSqlOutboxRepository.cs`, `src/EricksonLopez.Inbox.EntityFrameworkCore/InboxModelBuilderExtensions.cs`)
  - **Previous State**: Custom `SchemaName`, `TableName`, and storage column/function options were interpolated into SQL templates without regex validation.
  - **Current State**: All relational Outbox, DeadLetter, and Inbox repository/store constructors and `InboxModelBuilderExtensions.MapInboxEntries` enforce `^[a-zA-Z0-9_]+$` (and safe SQL function signatures in PostgreSQL), throwing `ArgumentException` on invalid identifiers.
  - **Impact**: Configurations supplying hyphens, spaces, dots, quotes, or brackets in `SchemaName` or `TableName` throw `ArgumentException` during startup or DI resolution.
  - **Migration**: Configure unquoted alphanumeric-and-underscore SQL identifiers matching `^[a-zA-Z0-9_]+$`.
    ```csharp
    // Before
    using EricksonLopez.Outbox;

    var options = new OutboxRuntimeOptions { SchemaName = "my-app", TableName = "outbox-messages" };

    // After
    using EricksonLopez.Outbox;

    var options = new OutboxRuntimeOptions { SchemaName = "my_app", TableName = "outbox_messages" };
    ```

- **BC-029: Single-Use Disposal Semantics in `OutboxMessageBuilder<TMessage>.StoreAsync`**
  - **Component**: `OutboxMessageBuilder<TMessage>.StoreAsync` (`src/EricksonLopez.Outbox/OutboxMessageBuilder.cs`)
  - **Previous State**: Re-invoking `StoreAsync` on an already stored `OutboxMessageBuilder<TMessage>` could re-persist or touch returned `ArrayPool<MetadataEntry>` buffers.
  - **Current State**: `StoreAsync` atomically marks `_disposed` via `Interlocked.Exchange` prior to persistence and throws `ObjectDisposedException` on reuse (`WithHeader` also guards against disposal).
  - **Impact**: Callers reusing a single `OutboxMessageBuilder<TMessage>` instance across multiple `StoreAsync` or `WithHeader` calls throw `ObjectDisposedException`.
  - **Migration**: Create a fresh builder per message via `outbox.Publish(message)`.
    ```csharp
    // Before
    using System.Threading;
    using EricksonLopez.Outbox;

    var builder = outbox.Publish(evt).WithTransaction(tx);
    await builder.StoreAsync(ct);
    await builder.StoreAsync(ct); // Throws ObjectDisposedException in 4.0.0

    // After
    using System.Threading;
    using EricksonLopez.Outbox;

    await outbox.Publish(evt).WithTransaction(tx).StoreAsync(ct);
    await outbox.Publish(evt2).WithTransaction(tx).StoreAsync(ct);
    ```

- **BC-030: Mandatory Active `DbTransaction` Precondition on `PostgreSqlOutboxRepository.InsertBulkAsync` Transactional Overload**
  - **Component**: `PostgreSqlOutboxRepository.InsertBulkAsync` (`src/EricksonLopez.Outbox.Storage.PostgreSql/PostgreSqlOutboxRepository.cs`)
  - **Previous State**: The transactional `InsertBulkAsync(records, transaction, ct)` overload did not uniformly enforce an active non-null PostgreSQL `DbTransaction` via `ValidateTransaction`.
  - **Current State**: Throws `ArgumentNullException` if `transaction` is `null` and `InvalidOperationException` if `transaction.Connection` or `transaction.Transaction` is null or not an `NpgsqlTransaction`.
  - **Impact**: Callers invoking the transactional `InsertBulkAsync` overload with a null or non-transactional context fail fast with `ArgumentNullException` / `InvalidOperationException`.
  - **Migration**: Pass an active started `DbTransaction` wrapped in `IOutboxTransactionContext`, or call the non-transactional `InsertBulkAsync(records, ct)` overload for standalone binary COPY.
    ```csharp
    // Before
    using System.Threading;
    using EricksonLopez.Outbox.Persistence;

    await repo.InsertBulkAsync(messages, new OutboxTransactionContext(conn, null!), ct);

    // After
    using System.Threading;
    using EricksonLopez.Outbox.Persistence;

    await using var tx = await conn.BeginTransactionAsync(ct);
    await repo.InsertBulkAsync(messages, tx.ToOutboxContext(), ct);
    ```

- **BC-031: Automatic Poison-Pill Transition to `DeadLettered` (`state = 4`) During `ReclaimStaleMessagesAsync` Across All 8 Storage Providers**
  - **Component**: `ReclaimStaleMessagesAsync` across `PostgreSql`, `SqlServer`, `MySql`, `MariaDb`, `Oracle`, `Sqlite`, `MongoDb`, and `EntityFrameworkCore` (`src/EricksonLopez.Outbox.Storage.PostgreSql/PostgreSqlOutboxRepository.cs`)
  - **Previous State**: `ReclaimStaleMessagesAsync` reset stale `InFlight` (`state = 1`) messages unconditionally back to `Pending` (`state = 0`), enabling infinite poison-message crash loops.
  - **Current State**: All 8 Outbox storage backends evaluate `retry_count + 1 >= MaxRetryCount` during reclamation and transition exhausted messages directly to `DeadLettered` (`state = 4`).
  - **Impact**: Exhausted stale messages stop re-entering `FetchPendingAsync` (`state IN (0, 3)`) and require operational DLQ inspection or replay.
  - **Migration**: Query `IDeadLetterRepository` (or `state = 4`) for quarantined poison messages and configure `OutboxRuntimeOptions.MaxRetryCount` appropriately.
    ```csharp
    // Before
    using EricksonLopez.Outbox;

    // Stale messages always returned to Pending (state = 0) regardless of retry_count

    // After
    using EricksonLopez.Outbox;
    using Microsoft.Extensions.DependencyInjection;

    builder.Services.AddOutbox(o => o.ConfigureRuntimeOptions(ro => ro.MaxRetryCount = 5));
    ```

- **BC-032: Native AOT and Trimming Capability Flags Disabled (`IsAotCompatible=false`) on 8 Reflection-Dependent Packages**
  - **Component**: `EntityFrameworkCore`, `Storage.MongoDb`, `Storage.Oracle`, `Storage.SqlServer`, `Brokers.GooglePubSub`, `Dapr`, `Serialization.MessagePack`, `Serialization.Protobuf` (`src/EricksonLopez.Outbox.EntityFrameworkCore/EricksonLopez.Outbox.EntityFrameworkCore.csproj`)
  - **Previous State**: Those 8 packages inherited `<IsAotCompatible>true</IsAotCompatible>` and `<IsTrimmable>true</IsTrimmable>` from `Directory.Build.props`.
  - **Current State**: Explicitly set `<IsAotCompatible>false</IsAotCompatible>` (and `<IsTrimmable>false</IsTrimmable>` on `SqlServer`, `GooglePubSub`, and `MessagePack`) to accurately reflect reflection/IL-emit requirements in their underlying third-party drivers.
  - **Impact**: Native AOT applications (`<PublishAot>true</PublishAot>`) referencing those 8 packages surface trim/AOT warnings (`IL2026`/`IL3050`) when treated as errors.
  - **Migration**: Use AOT-compatible storage and broker packages (`PostgreSql`, `MySql`, `MariaDb`, `Sqlite`, `RabbitMQ`, `Kafka`, `AzureServiceBus`, `AwsSqs`, `Nats`, `RedisStreams`) with `NativeAotJsonSerializer` for `<PublishAot>true</PublishAot>` deployments.
    ```xml
    <!-- Before -->
    <PackageReference Include="EricksonLopez.Outbox.Storage.SqlServer" Version="3.0.0" />

    <!-- After (for PublishAot=true targets) -->
    <PackageReference Include="EricksonLopez.Outbox.Storage.PostgreSql" Version="4.0.0" />
    ```

- **BC-033: Roslyn Analyzers (`OUTBOX001`–`OUTBOX013`) and Source Generators Packaged under `analyzers/dotnet/cs`**
  - **Component**: `EricksonLopez.Outbox.Analyzers` and `EricksonLopez.Outbox.SourceGenerators` (`src/EricksonLopez.Outbox.Analyzers/EricksonLopez.Outbox.Analyzers.csproj`)
  - **Previous State**: Both packages packed their assemblies under `lib/netstandard2.0/` instead of `analyzers/dotnet/cs/`, preventing NuGet consumers from automatically executing `OUTBOX001`–`OUTBOX013` and `OutboxTypeMappingGenerator`.
  - **Current State**: Both packages set `<IsRoslynComponent>true</IsRoslynComponent>`, `<IncludeBuildOutput>false</IncludeBuildOutput>`, `<DevelopmentDependency>true</DevelopmentDependency>`, and pack under `analyzers/dotnet/cs/`, enabling all 13 diagnostics (including Error-severity `OUTBOX001`, `OUTBOX002`, `OUTBOX005`, `OUTBOX008`, `OUTBOX010`, `OUTBOX012`, `OUTBOX013`) during consumer builds.
  - **Impact**: Projects referencing `EricksonLopez.Outbox.Analyzers` under `<TreatWarningsAsErrors>true</TreatWarningsAsErrors>` fail compilation on non-compliant outbox patterns (`OUTBOX001`–`OUTBOX013`).
  - **Migration**: Ensure message types declare `public Guid Id`, `[OutboxMessage("alias")]`, `[JsonSerializable(typeof(T))]`, and transactional `.WithTransaction(...)` chains.
    ```csharp
    // Before (fails OUTBOX001 / OUTBOX002 / OUTBOX013)
    public sealed record OrderPlaced(string OrderNumber);

    // After
    using System;
    using System.Text.Json.Serialization;
    using EricksonLopez.Outbox.Contracts;

    [OutboxMessage("order.placed.v1")]
    public sealed record OrderPlaced(Guid Id, string OrderNumber);

    [JsonSerializable(typeof(OrderPlaced))]
    public partial class AppOutboxJsonContext : JsonSerializerContext;
    ```

- **BC-034: Binary-Breaking Constructor Signature Extensions Across `DispatchContext`, Repositories, and Framework Bridges**
  - **Component**: `DispatchContext`, `OutboxPublishBehavior`, `OutboxOutgoingStep`, `OutboxMessageProducer`, `OutboxNotificationHandler<T>`, `OutboxNotificationPublisher`, `MongoDbOutboxRepository`, `SqliteOutboxRepository` (`src/EricksonLopez.Outbox/Core/DispatchContext.cs`)
  - **Previous State**: Existing constructors lacked trailing optional `ITenantBrokerRouter?`, `IOutboxTransactionContextAccessor?`, or `TimeProvider?` parameters.
  - **Current State**: Trailing optional parameters were appended to the primary constructors without preserving the original parameter-count constructor overloads in IL.
  - **Impact**: Precompiled third-party assemblies invoking the prior constructor signatures fail with `MissingMethodException` until recompiled against `4.0.0`.
  - **Migration**: Recompile downstream assemblies against `4.0.0` (source invocations remain compatible) or pass the new optional dependency explicitly.
    ```csharp
    // Before (precompiled 3.0.0 IL binds 2-arg ctor)
    using System.Threading;
    using EricksonLopez.Outbox;

    var ctx = new DispatchContext(CancellationToken.None, attempt: 1);

    // After (recompiled against 4.0.0 3-arg ctor)
    using System.Threading;
    using EricksonLopez.Outbox;

    var ctx = new DispatchContext(CancellationToken.None, attempt: 1, tenantBrokerRouter: null);
    ```

- **BC-035: JSON Secret Field Redaction in `DefaultErrorSanitizer` and `IErrorSanitizer.Sanitize(string)` Expansion**
  - **Component**: `IErrorSanitizer` (`src/EricksonLopez.Outbox/Diagnostics/IErrorSanitizer.cs`) and `DefaultErrorSanitizer` (`src/EricksonLopez.Outbox/Diagnostics/DefaultErrorSanitizer.cs`)
  - **Previous State**: `IErrorSanitizer` only declared `Sanitize(Exception)`, and `DefaultErrorSanitizer` did not redact JSON secret properties (`password`, `token`, `apiKey`, `clientSecret`, `cardNumber`, `cvv`, `ssn`, etc.) in raw text or fallback payload logs.
  - **Current State**: `IErrorSanitizer` adds `string Sanitize(string text) => text;` (default interface method), and `DefaultErrorSanitizer` redacts JSON secret fields to `"***REDACTED***"` prior to dead-letter fallback logging.
  - **Impact**: Diagnostics tests or log parsers asserting unmasked JSON secret fields in `DefaultErrorSanitizer.Sanitize` or DLQ fallback logs observe `"***REDACTED***"`.
  - **Migration**: Update log assertions to expect `"***REDACTED***"` for sensitive JSON keys, or override `Sanitize(string text)` in a custom `IErrorSanitizer`.
    ```csharp
    // Before (raw JSON secret remained unmasked in string sanitization)
    using EricksonLopez.Outbox.Diagnostics;

    var sanitizer = new DefaultErrorSanitizer();

    // After (Sanitize(string) masks JSON secret keys)
    using EricksonLopez.Outbox.Diagnostics;

    IErrorSanitizer sanitizer = new DefaultErrorSanitizer();
    string safeJson = sanitizer.Sanitize("{\"apiKey\":\"secret-123\"}"); // {"apiKey":"***REDACTED***"}
    ```

- **BC-036: Upstream Ecosystem `MAJOR` Contract Upgrades (`Events 3.0.0`, `Idempotency 3.0.0`, `Mediator 3.0.0`)**
  - **Component**: `Directory.Packages.props`, `EricksonLopez.Inbox.Abstractions`, `EricksonLopez.Inbox.Events`, `EricksonLopez.Outbox.Events`, `EricksonLopez.Outbox.Mediator` (`Directory.Packages.props`)
  - **Previous State**: Consumed `EricksonLopez.Idempotency.Abstractions` `2.0.0`, `EricksonLopez.Events.Contracts` `2.0.0`, and `EricksonLopez.Mediator` `2.0.0`.
  - **Current State**: Upgraded to `EricksonLopez.Idempotency.Abstractions` `3.0.0`, `EricksonLopez.Events.Contracts` `3.0.0`, `EricksonLopez.Events.CloudEvents` `3.0.0`, and `EricksonLopez.Mediator` `3.0.0`.
  - **Impact**: Applications mixing `2.0.0` upstream packages with `dotnet-outbox` `4.0.0` encounter NuGet downgrade errors (`NU1605`) or binary type mismatches across `IEventPublisher`, `CloudEvent<T>`, `IIdempotencyStore`, and `INotificationHandler<T>`.
  - **Migration**: Upgrade all `EricksonLopez.Events.*`, `EricksonLopez.Idempotency.*`, and `EricksonLopez.Mediator` references to `3.0.0`.
    ```xml
    <!-- Before -->
    <PackageReference Include="EricksonLopez.Events.Contracts" Version="2.0.0" />
    <PackageReference Include="EricksonLopez.Idempotency.Abstractions" Version="2.0.0" />
    <PackageReference Include="EricksonLopez.Mediator" Version="2.0.0" />

    <!-- After -->
    <PackageReference Include="EricksonLopez.Events.Contracts" Version="3.0.0" />
    <PackageReference Include="EricksonLopez.Idempotency.Abstractions" Version="3.0.0" />
    <PackageReference Include="EricksonLopez.Mediator" Version="3.0.0" />
    ```

- **BC-037: `TransactionRequiredAnalyzer` Sealed (`OUTBOX010`)**
  - **Component**: `TransactionRequiredAnalyzer` (`src/EricksonLopez.Outbox.Analyzers/TransactionRequiredAnalyzer.cs`)
  - **Previous State**: `public class TransactionRequiredAnalyzer : DiagnosticAnalyzer` was unsealed.
  - **Current State**: Changed declaration to `public sealed class TransactionRequiredAnalyzer : DiagnosticAnalyzer`.
  - **Impact**: External analyzer extensions subclassing `TransactionRequiredAnalyzer` fail compilation (`CS0509`).
  - **Migration**: Compose or configure `OUTBOX010` via `.editorconfig` instead of subclassing `TransactionRequiredAnalyzer`.
    ```csharp
    // Before
    using EricksonLopez.Outbox.Analyzers;

    public sealed class CustomTxAnalyzer : TransactionRequiredAnalyzer { }

    // After
    using EricksonLopez.Outbox.Analyzers;

    // Configure severity via .editorconfig: dotnet_diagnostic.OUTBOX010.severity = error
    var analyzer = new TransactionRequiredAnalyzer();
    ```

### Added
- **CloudEvents v1.0 Envelope & Source-Generated `JsonSerializerContext` (`ADR-063`)**: Added Native AOT `OutboxCloudEventEnvelope`, `OutboxCloudEventsJsonSerializerContext`, and `OutboxCloudEventExtensions` in `EricksonLopez.Outbox` plus bidirectional `CloudEvent<JsonElement>` / `CloudEvent<byte[]>` mapping (`OutboxCloudEventBridgeExtensions`) in `EricksonLopez.Outbox.Events` (`EricksonLopez.Events.CloudEvents`).
- **Dedicated `EricksonLopez.Outbox.OpenTelemetry` Package**: Added W3C `traceparent`, `tracestate`, and `baggage` distributed trace propagation via `OutboxW3CTracePropagator`.
- **Unified `EricksonLopez.Inbox.*` Provider Family & DLQ Replay**: Added `EricksonLopez.Inbox.AspNetCore`, `EricksonLopez.Inbox.Events`, `EricksonLopez.Inbox.{PostgreSql,SqlServer,MySql,MariaDb,Oracle,Sqlite,EntityFrameworkCore}`, `IInboxDeadLetterStore`, `InMemoryInboxDeadLetterStore`, and `PostgreSqlInboxDeadLetterStore` with Row-Level Security (RLS) replay, purge, and operational metrics.
- **Active Lease Renewal & Tenant Broker Routing**: Added `OutboxDispatcherOptions.EnableAutoLeaseRenewal` / `LeaseRenewalInterval`, `OutboxRuntimeOptions.MaxRetryCount`, `IOutboxRepository.RenewLeaseAsync`, `ITenantBrokerRouter` integration on `DispatchContext`, `OutboxMessageBuilder.WithCompanyId` / `WithAmbientTransaction`, `AmbientOutboxTransactionContextAccessor`, `AmbientOutboxDispatchContextAccessor`, `ScopedOutboxCollector`, `DefaultOutboxJsonSerializer`, and PostgreSQL `RlsAwarePostgreSqlOutboxStorage` / `PostgreSqlSessionContext`.

### Changed
- **`OutboxRuntimeOptions.InstanceId` & `InMemoryOutboxStoreRepository` Usability**: Added public `set` accessor on `OutboxRuntimeOptions.InstanceId` and optional `TimeProvider? timeProvider = null` default on `InMemoryOutboxStoreRepository`.
- **Storage Parity Across 8 Providers**: Standardized `owner_id` fencing, `DeleteOnDispatch` soft-delete retention, `Failed (3)` retry eligibility, parameterized `IN (...)` clauses in SQLite/MySQL/MariaDB, binary-safe `BYTEA` payload persistence in PostgreSQL, atomic `FindOneAndUpdate` in MongoDB, and caller-transaction `DbContext` binding in Entity Framework Core.
- **Broker Transports & Dual Inbox Compensation**: Enabled RabbitMQ mandatory broker-return detection, Kafka partition-key routing and synchronous flush guard, AWS SQS FIFO `MessageGroupId`/`MessageDeduplicationId` + 10-attribute cap, Google Pub/Sub ordering-key resume, NATS JetStream `PubAck` mode, and non-transactional Inbox compensation across MassTransit/Events consumers.
- **Roslyn Source Generator Incremental Caching**: Improved nested/generic type discovery and value-equatable pipeline caching in `OutboxTypeMappingGenerator` with zero `CS8622` suppressions.

### Removed
- **Retired Legacy Packages & Types**: Removed `EricksonLopez.Outbox.Inbox`, `EricksonLopez.Outbox.Inbox.AspNetCore`, `EricksonLopez.Outbox.Inbox.Events`, `EricksonLopez.Result` core dependency, `IIdempotencyRepository`, `IdempotencyRecord`, `OutboxInboxOptions`, `InboxIdempotencyChecker`, `InboxCleanupService`, `FakeIdempotencyRepository`, `FakeInboxIdempotencyChecker`, `Lease`, `Lock`, `Publisher`, `FailedMessage`, `InboxMessage`, and `ITenantConnectionResolver`.

### Fixed
- **Core Producer & Dispatcher Hardening**: Enforced `MaxMessageAge` 1-hour grace buffer and sub-day precision, implemented producer `MaxStoreRatePerSecond` sliding-window rate limiting, ensured `OutboxChannel` graceful shutdown drain and `IncrementRetryCount=false` claim release, separated transient retry exhaustion from fatal DLQ classification, and preserved `IncludeMessageTypeTag=false` cardinality bounds.

### Security
- **Supply Chain & Build Hardening**: Removed global `NoWarn` suppressions of NuGet vulnerability advisories (`NU1901`–`NU1904`), pinned compiler versions (`<LangVersion>14.0</LangVersion>`, `<AnalysisLevel>10.0-recommended</AnalysisLevel>`), upgraded transitive security pins (`System.Text.Json`, `System.Security.Cryptography.Pkcs`, `Microsoft.Bcl.Cryptography`, `SQLitePCLRaw.lib.e_sqlite3`), isolated `nuget.config` with `<clear />` and `<packageSourceMapping>`, and gated sibling `<ProjectReference>` edges behind `-p:UseLocalSiblingProjects=true`.
- **Database & CI Security**: Added PostgreSQL RLS policy DDL (`PostgreSqlOutboxRlsDdl`, `PostgreSqlInboxDeadLetterStore`), regex SQL identifier validation, `DefaultErrorSanitizer` JSON secret redaction, and 40-char SHA-pinned GitHub Actions workflows with least-privilege permissions.

## [3.0.0] - 2026-09-25

### Breaking Changes

- **BC-018: Introduction of Strict Null Guard in `DbTransactionContext` Constructor**
  - **Component**: `DbTransactionContext` (`src/EricksonLopez.Outbox.Abstractions/Persistence/DbTransactionContext.cs`)
  - **Previous State**: `public DbTransactionContext(DbTransaction dbTransaction)` permitted `null` without throwing, setting `DbTransaction = null`.
  - **Current State**: The constructor strictly validates the argument and throws `ArgumentNullException` if `dbTransaction` is `null`.
  - **Impact**: Applications or unit tests passing `null!` to `new DbTransactionContext(...)` throw `ArgumentNullException`.
  - **Migration**: Ensure a valid non-null `DbTransaction` instance is passed when instantiating `DbTransactionContext`. For non-relational or mock contexts, use custom implementations of `IOutboxTransactionContext`.
    ```csharp
    // Before: Passing null was silently accepted
    using EricksonLopez.Outbox.Persistence;

    var context = new DbTransactionContext(null!);

    // After: Throws ArgumentNullException on null transaction
    using System.Data.Common;
    using EricksonLopez.Outbox.Persistence;

    await using DbTransaction transaction = await connection.BeginTransactionAsync();
    var context = new DbTransactionContext(transaction);
    ```

- **BC-019: Sanitization and Masking of Credentials in `DefaultErrorSanitizer`**
  - **Component**: `DefaultErrorSanitizer` (`src/EricksonLopez.Outbox/Diagnostics/DefaultErrorSanitizer.cs`)
  - **Previous State**: `DefaultErrorSanitizer.Sanitize(Exception)` returned the unmutated `exception.Message`.
  - **Current State**: Passwords, connection string credentials (`password=***REDACTED***`), and Authorization Bearer tokens (`Bearer ***REDACTED***`) are masked using source-generated regular expressions before persisting to dead-letter storage.
  - **Impact**: Systems or test assertions performing exact string matching on raw credential values in dead-letter error logs observe `***REDACTED***`.
  - **Migration**: Update downstream log assertions to expect masked tokens (`***REDACTED***`). If raw unmasked messages are required for internal debugging, register a custom `IErrorSanitizer` implementation.
    ```csharp
    // Before: Error messages with passwords were kept unmasked
    using System;
    using EricksonLopez.Outbox.Diagnostics;

    var sanitizer = new DefaultErrorSanitizer();
    string msg = sanitizer.Sanitize(new Exception("Failed connecting with password=SuperSecret123"));

    // After: Credentials, connection strings, and tokens are redacted
    using System;
    using EricksonLopez.Outbox.Diagnostics;

    var sanitizer = new DefaultErrorSanitizer();
    string msg = sanitizer.Sanitize(new Exception("Failed connecting with password=SuperSecret123"));
    ```

### Added
- **Credential & Secret Redaction in Error Column (`DefaultErrorSanitizer`)**: Implemented source-generated regex sanitization redacting secrets prior to DLQ storage.
- **Benchmark Regression Quality Gate**: Introduced `scripts/verify-benchmark-gate.ps1` with unit tests asserting against `benchmarks/results/baseline.json`.
- **Native AOT Executable Smoke Test**: Added `EricksonLopez.Outbox.AotSmokeTest` and CI workflow (`aot-smoke-test.yml`).

### Changed
- **Backoff Delay Calculation Hardening (`OutboxChannel`)**: Clamped retry attempt exponent using `Math.Clamp(attempt - 1, 0, 10)` in `CalculateBackoffDelay`.
- **Per-Instance JSON Type Info Resolution (`NativeAotJsonSerializer`)**: Eliminated static `TypeInfoCache` in favor of per-instance `GetTypeInfo<TMessage>()` lookups.
- **Batch Parameterized Failure Updates in Storage Providers**: Optimized `MarkAsFailedAsync` across SQL storage repositories using dynamic parameterized ID lists.
- **Ordering Guarantee Documentation (`OutboxDispatcherOptions`)**: Added explicit XML documentation detailing global FIFO order vs aggregate-level causal ordering.

### Fixed
- **Constructor Assertion in `DbTransactionContextTests`**: Corrected test verification on null transaction initialization.

## [2.0.0] - 2026-08-30

### Breaking Changes

- **BC-001: Deletion of `IIntegrationEvent` Interface (`EricksonLopez.Outbox.Contracts`)**
  - **Component**: `OutboxMessageAttribute` (`src/EricksonLopez.Outbox.Abstractions/Contracts/OutboxMessageAttribute.cs`)
  - **Previous State**: `IIntegrationEvent : IMessage` existed in `EricksonLopez.Outbox.Contracts.dll` as the base contract for integration events.
  - **Current State**: `IIntegrationEvent` is deleted; message publication operates on POCO types annotated with `[OutboxMessage]` or `EricksonLopez.Outbox.Events`.
  - **Impact**: Compile-time breaking change (`CS0246`) for applications implementing `IIntegrationEvent` or referencing `EricksonLopez.Outbox.Contracts`.
  - **Migration**: Remove `: IIntegrationEvent` inheritance and decorate message models with `[OutboxMessage("alias")]`.
    ```csharp
    // Before
    using System;
    using EricksonLopez.Outbox.Contracts;

    public sealed record OrderCreated(Guid Id) : IIntegrationEvent;

    // After
    using System;
    using EricksonLopez.Outbox.Contracts;

    [OutboxMessage("order.created.v1")]
    public sealed record OrderCreated(Guid Id);
    ```

- **BC-002: Removal of `Publish<TMessage>` Interface Method from `IOutbox`**
  - **Component**: `IOutbox` (`src/EricksonLopez.Outbox.Abstractions/IOutbox.cs`) and `OutboxPublishExtensions`
  - **Previous State**: `IOutbox` contained the instance method `OutboxMessageBuilder<TMessage> Publish<TMessage>(TMessage message)`.
  - **Current State**: `IOutbox` contains only `StoreAsync` overloads; `outbox.Publish(message)` is provided as an extension method in `EricksonLopez.Outbox.OutboxPublishExtensions`.
  - **Impact**: Unit tests mocking `IOutbox.Publish(...)` directly, custom `IOutbox` decorators, and uncompiled binary consumers fail (`CS1061` / `MissingMethodException`).
  - **Migration**: Mock `IOutbox.StoreAsync(...)` in tests and import `using EricksonLopez.Outbox;` for the `Publish` extension method.
    ```csharp
    // Before
    using System.Threading;
    using EricksonLopez.Outbox.Abstractions;

    // Mocked IOutbox.Publish(...) directly on the interface

    // After
    using System.Threading;
    using EricksonLopez.Outbox;

    await outbox.Publish(orderEvent).WithTransaction(tx).StoreAsync(CancellationToken.None);
    ```

- **BC-003: Rename and Relocation of `MessageMetadata` to `OutboxMessageMetadata`**
  - **Component**: `OutboxMessageMetadata` (`src/EricksonLopez.Outbox.Abstractions/OutboxMessageMetadata.cs`)
  - **Previous State**: `struct MessageMetadata` was defined in namespace `EricksonLopez.Outbox` inside `EricksonLopez.Outbox.dll`.
  - **Current State**: Renamed to `readonly struct OutboxMessageMetadata` and moved to `EricksonLopez.Outbox.Abstractions.dll` (retaining namespace `EricksonLopez.Outbox`).
  - **Impact**: Compile-time (`CS0246`) and binary (`TypeLoadException`) breaking change for code referencing `MessageMetadata`.
  - **Migration**: Replace `MessageMetadata` with `OutboxMessageMetadata`, reference `EricksonLopez.Outbox.Abstractions`, and recompile.
    ```csharp
    // Before
    using EricksonLopez.Outbox;

    var meta = new MessageMetadata(correlationId, causationId, null);

    // After
    using EricksonLopez.Outbox;

    var meta = new OutboxMessageMetadata(correlationId, causationId, messageType: null);
    ```

- **BC-004: Assembly Segregation and Extraction of `EricksonLopez.Outbox.Abstractions.dll`**
  - **Component**: `EricksonLopez.Outbox.Abstractions` (`src/EricksonLopez.Outbox.Abstractions/EricksonLopez.Outbox.Abstractions.csproj`)
  - **Previous State**: Core abstractions (`IOutbox`, `OutboxMessageStatus`, `[OutboxMessage]`, `IOutboxTransactionContext`, `IRelationalOutboxTransactionContext`, `DbTransactionContext`, `IOutboxSerializer`) resided in `EricksonLopez.Outbox.dll`.
  - **Current State**: All foundational interfaces and attributes are extracted to `EricksonLopez.Outbox.Abstractions.dll` without binary `[TypeForwardedTo]` in `EricksonLopez.Outbox.dll`.
  - **Impact**: Precompiled assemblies compiled against `1.0.0` referencing those types in `EricksonLopez.Outbox.dll` throw `TypeLoadException`.
  - **Migration**: Reference `EricksonLopez.Outbox.Abstractions` in domain/application layers and recompile downstream projects.
    ```xml
    <!-- Before -->
    <PackageReference Include="EricksonLopez.Outbox" Version="1.0.0" />

    <!-- After (in domain/application contract projects) -->
    <PackageReference Include="EricksonLopez.Outbox.Abstractions" Version="2.0.0" />
    ```

- **BC-005: Signature Modification in `IBrokerPublisher.PublishRawAsync`**
  - **Component**: `IBrokerPublisher.PublishRawAsync` (`src/EricksonLopez.Outbox/Core/IBrokerPublisher.cs`)
  - **Previous State**: `ValueTask<DispatchResult> PublishRawAsync(OutboxMessage message, MessageMetadata metadata, DispatchContext context)`.
  - **Current State**: Parameter 2 type changed from `MessageMetadata` to `OutboxMessageMetadata`.
  - **Impact**: Custom `IBrokerPublisher` implementations fail to compile (`CS0535`) until updated.
  - **Migration**: Update parameter 2 of `PublishRawAsync` to `OutboxMessageMetadata` and recompile.
    ```csharp
    // Before
    using System.Threading.Tasks;
    using EricksonLopez.Outbox;

    public ValueTask<DispatchResult> PublishRawAsync(OutboxMessage message, MessageMetadata metadata, DispatchContext context)
        => ValueTask.FromResult(DispatchResult.Ok());

    // After
    using System.Threading.Tasks;
    using EricksonLopez.Outbox;

    public ValueTask<DispatchResult> PublishRawAsync(OutboxMessage message, OutboxMessageMetadata metadata, DispatchContext context)
        => ValueTask.FromResult(DispatchResult.Ok());
    ```

- **BC-006: Signature Modification in `IOutbox.StoreAsync`**
  - **Component**: `IOutbox.StoreAsync` (`src/EricksonLopez.Outbox.Abstractions/IOutbox.cs`)
  - **Previous State**: `IOutbox.StoreAsync` overloads accepted `MessageMetadata metadata`.
  - **Current State**: Parameter 3 type changed from `MessageMetadata` to `OutboxMessageMetadata` returning `ValueTask`.
  - **Impact**: Custom `IOutbox` decorators and explicit callers passing `MessageMetadata` fail to compile (`CS0535` / `CS1503`).
  - **Migration**: Update `StoreAsync` parameter types and callers to `OutboxMessageMetadata`.
    ```csharp
    // Before
    using System.Threading;
    using EricksonLopez.Outbox;

    await outbox.StoreAsync(evt, tx, new MessageMetadata(corrId, null, null), ct);

    // After
    using System.Threading;
    using EricksonLopez.Outbox;

    await outbox.StoreAsync(evt, tx, new OutboxMessageMetadata(corrId, null, null), deliverAt: null, ct);
    ```

- **BC-007: Signature Modification in `IOutboxMiddleware.InvokeAsync` and `OutboxPipelineDelegate`**
  - **Component**: `IOutboxMiddleware.InvokeAsync` (`src/EricksonLopez.Outbox/Pipeline/IOutboxMiddleware.cs`)
  - **Previous State**: `IOutboxMiddleware.InvokeAsync` and `OutboxPipelineDelegate` accepted `MessageMetadata`.
  - **Current State**: Parameter type changed to `OutboxMessageMetadata`.
  - **Impact**: Custom pipeline middlewares fail to compile (`CS0535`) until updated.
  - **Migration**: Update custom middleware `InvokeAsync` signatures to accept `OutboxMessageMetadata`.
    ```csharp
    // Before
    using System.Threading;
    using System.Threading.Tasks;
    using EricksonLopez.Outbox;
    using EricksonLopez.Outbox.Pipeline;

    public ValueTask<DispatchResult> InvokeAsync(OutboxMessage msg, MessageMetadata meta, OutboxPipelineDelegate next, CancellationToken ct)
        => next(msg, meta, ct);

    // After
    using System.Threading;
    using System.Threading.Tasks;
    using EricksonLopez.Outbox;
    using EricksonLopez.Outbox.Pipeline;

    public ValueTask<DispatchResult> InvokeAsync(OutboxMessage msg, OutboxMessageMetadata meta, OutboxPipelineDelegate next, CancellationToken ct)
        => next(msg, meta, ct);
    ```

- **BC-008: Property Type Modification in `MessageEnvelope<T>.Metadata`**
  - **Component**: `MessageEnvelope<T>` (`src/EricksonLopez.Outbox/Core/MessageEnvelope.cs`)
  - **Previous State**: `public readonly record struct MessageEnvelope<T>(T Payload, MessageMetadata Metadata)`.
  - **Current State**: `public readonly record struct MessageEnvelope<T>(T Payload, OutboxMessageMetadata Metadata)`.
  - **Impact**: Consumers reading or constructing `MessageEnvelope<T>` with `MessageMetadata` fail compilation (`CS1503`).
  - **Migration**: Construct and read `MessageEnvelope<T>` using `OutboxMessageMetadata`.
    ```csharp
    // Before
    using EricksonLopez.Outbox;

    var envelope = new MessageEnvelope<OrderCreated>(evt, new MessageMetadata(null, null, null));

    // After
    using EricksonLopez.Outbox;

    var envelope = new MessageEnvelope<OrderCreated>(evt, new OutboxMessageMetadata(null, null, null));
    ```

- **BC-009: Removal of Native AOT and Trimming Support in `EricksonLopez.Outbox.MassTransit`**
  - **Component**: `EricksonLopez.Outbox.MassTransit` (`src/EricksonLopez.Outbox.MassTransit/EricksonLopez.Outbox.MassTransit.csproj`)
  - **Previous State**: `EricksonLopez.Outbox.MassTransit` set `<IsAotCompatible>true</IsAotCompatible>` and `<IsTrimmable>true</IsTrimmable>`.
  - **Current State**: `<IsAotCompatible>false</IsAotCompatible>` and `<IsTrimmable>false</IsTrimmable>` due to MassTransit reflection requirements.
  - **Impact**: Native AOT deployments referencing `EricksonLopez.Outbox.MassTransit` produce trim/AOT warnings or runtime failures.
  - **Migration**: Migrate Native AOT workloads from MassTransit to native broker packages (`EricksonLopez.Outbox.Brokers.*`).
    ```xml
    <!-- Before -->
    <PackageReference Include="EricksonLopez.Outbox.MassTransit" Version="1.0.0" />

    <!-- After (for PublishAot=true targets) -->
    <PackageReference Include="EricksonLopez.Outbox.Brokers.RabbitMQ" Version="2.0.0" />
    ```

- **BC-010: Strict Runtime Payload, Header, and Scheduling Validation Exceptions**
  - **Component**: `DefaultOutbox` (`src/EricksonLopez.Outbox/DefaultOutbox.cs`)
  - **Previous State**: Oversized payloads/headers or `deliverAt > MaxMessageAge` resulted in silent truncation or dispatcher starvation.
  - **Current State**: `IOutbox.StoreAsync` validates bounds and throws `OutboxPayloadTooLargeException`, `OutboxHeadersTooLargeException`, or `ArgumentOutOfRangeException`.
  - **Impact**: Callers storing oversized messages or scheduling beyond `MaxMessageAge` receive validation exceptions at store time.
  - **Migration**: Configure `OutboxRuntimeOptions.MaxPayloadSizeInBytes`, `MaxHeaderSizeInBytes`, and `MaxMessageAge` within operational bounds.
    ```csharp
    // Before (silent truncation or starvation on oversized payload / far-future deliverAt)
    using System;
    using EricksonLopez.Outbox;

    await outbox.Publish(largeEvent).WithTransaction(tx).WithDelay(TimeSpan.FromDays(60)).StoreAsync(ct);

    // After (ensure MaxMessageAge and MaxPayloadSizeInBytes cover requirements)
    using System;
    using EricksonLopez.Outbox;

    builder.Services.AddOutbox(o => o.ConfigureRuntimeOptions(ro =>
    {
        ro.MaxPayloadSizeInBytes = 2 * 1024 * 1024;
        ro.MaxMessageAge = TimeSpan.FromDays(90);
    }));
    ```

- **BC-011: Consolidation of PostgreSQL DDL Scripts into `Outbox_DDL.sql`**
  - **Component**: `Outbox_DDL.sql` (`src/EricksonLopez.Outbox.Storage.PostgreSql/Scripts/Outbox_DDL.sql`)
  - **Previous State**: PostgreSQL schema resided across four separate numbered scripts (`01_Init_Outbox.sql` through `04_ReclaimIndex.sql`).
  - **Current State**: Consolidated into a single idempotent deployment script `src/EricksonLopez.Outbox.Storage.PostgreSql/Scripts/Outbox_DDL.sql`.
  - **Impact**: Database migration runners executing the legacy four-file paths fail with file-not-found errors.
  - **Migration**: Update database deployment scripts to reference `Outbox_DDL.sql`.
    ```sql
    -- Before: Executed 01_Init_Outbox.sql, 02_Indexes.sql, 03_Partitioning.sql, 04_ReclaimIndex.sql

    -- After: Execute unified src/EricksonLopez.Outbox.Storage.PostgreSql/Scripts/Outbox_DDL.sql
    ```

- **BC-012: Segregation of Runtime and Poller Configuration Properties from `OutboxOptions`**
  - **Component**: `OutboxOptions` (`src/EricksonLopez.Outbox/Configuration/OutboxOptions.cs`)
  - **Previous State**: `OutboxOptions` exposed dispatcher, storage, and cleanup properties directly (`BatchSize`, `PollingInterval`, `MaxDegreeOfParallelism`, `ChannelCapacity`, `MaxRetryCount`, `SchemaName`, `TableName`, `MaxPayloadSizeInBytes`, `MaxHeaderSizeInBytes`, `ThrowOnUnregisteredType`, `MaxMessageAge`, `MaxBackoffSeconds`, `LargeTableThreshold`, `DeleteOnDispatch`, `MaxStoreRatePerSecond`, `ReclaimBatchLimit`, `IncludeMessageTypeTag`).
  - **Current State**: Segregated into `OutboxDispatcherOptions`, `OutboxRuntimeOptions`, and `OutboxCleanupOptions`.
  - **Impact**: Callers setting those properties directly on `OutboxOptions` fail compilation (`CS1061`).
  - **Migration**: Configure runtime settings via `options.ConfigureRuntimeOptions(...)` and dispatcher settings via `services.AddOutboxDispatcher(...)`.
    ```csharp
    // Before
    using EricksonLopez.Outbox;

    builder.Services.AddOutbox(o => { o.TableName = "messages"; });

    // After
    using EricksonLopez.Outbox;

    builder.Services.AddOutbox(o => o.ConfigureRuntimeOptions(ro => ro.TableName = "messages"));
    builder.Services.AddOutboxDispatcher(d => d.BatchSize = 250);
    ```

- **BC-013: Positional Constructor Nullability Changes in `OutboxMessage` Record**
  - **Component**: `OutboxMessage` (`src/EricksonLopez.Outbox.Abstractions/OutboxMessage.cs`)
  - **Previous State**: `OutboxMessage` positional constructor required non-nullable `string` for `CorrelationId`, `CausationId`, and `Error`, and `Extensions` was non-nullable.
  - **Current State**: `CorrelationId`, `CausationId`, `Error`, and `Extensions` are nullable (`string?` / `IReadOnlyDictionary<string, string>?`) and `string? TenantId` was added.
  - **Impact**: Code reading `CorrelationId`, `CausationId`, `Error`, or `Extensions` without null checks fails under `<Nullable>enable</Nullable>` and `<TreatWarningsAsErrors>true</TreatWarningsAsErrors>` (`CS8602`/`CS8604`).
  - **Migration**: Add null checks or null-coalescing when reading nullable `OutboxMessage` properties.
    ```csharp
    // Before
    using EricksonLopez.Outbox;

    int len = message.CorrelationId.Length;

    // After
    using EricksonLopez.Outbox;

    int len = message.CorrelationId?.Length ?? 0;
    ```

- **BC-014: Namespace Relocation of `OutboxHealthCheckExtensions`**
  - **Component**: `OutboxHealthCheckExtensions` (`src/EricksonLopez.Outbox/Hosting/OutboxHealthCheckExtensions.cs`)
  - **Previous State**: `OutboxHealthCheckExtensions` resided in namespace `EricksonLopez.Outbox.Hosting`.
  - **Current State**: Relocated to root namespace `EricksonLopez.Outbox`.
  - **Impact**: Callers importing only `EricksonLopez.Outbox.Hosting` without `EricksonLopez.Outbox` fail compilation (`CS1061`).
  - **Migration**: Import `using EricksonLopez.Outbox;` where `AddOutbox` health checks are registered.
    ```csharp
    // Before
    using EricksonLopez.Outbox.Hosting;

    builder.Services.AddHealthChecks().AddOutbox();

    // After
    using EricksonLopez.Outbox;
    using Microsoft.Extensions.DependencyInjection;

    builder.Services.AddHealthChecks().AddOutbox();
    ```

- **BC-015: Assembly Relocation of `MetadataEntry` Struct to `EricksonLopez.Outbox.Abstractions.dll`**
  - **Component**: `MetadataEntry` (`src/EricksonLopez.Outbox.Abstractions/MetadataEntry.cs`)
  - **Previous State**: `public readonly record struct MetadataEntry(string Key, string Value)` was defined in `EricksonLopez.Outbox.dll`.
  - **Current State**: Moved to `EricksonLopez.Outbox.Abstractions.dll` (preserving namespace `EricksonLopez.Outbox`).
  - **Impact**: Precompiled binaries expecting `MetadataEntry` in `EricksonLopez.Outbox.dll` fail with `TypeLoadException`.
  - **Migration**: Reference `EricksonLopez.Outbox.Abstractions` and recompile downstream assemblies.
    ```csharp
    // Before (compiled against EricksonLopez.Outbox 1.0.0)
    using EricksonLopez.Outbox;

    var entry = new MetadataEntry("x-trace", "123");

    // After (recompiled against EricksonLopez.Outbox.Abstractions)
    using EricksonLopez.Outbox;

    var entry = new MetadataEntry("x-trace", "123");
    ```

- **BC-016: Renaming of SQL Server Deployment DDL Script to `Outbox_DDL.sql`**
  - **Component**: `Outbox_DDL.sql` (`src/EricksonLopez.Outbox.Storage.SqlServer/Scripts/Outbox_DDL.sql`)
  - **Previous State**: SQL Server schema script was located at `src/EricksonLopez.Outbox.Storage.SqlServer/Scripts/01_Init_Outbox.sql`.
  - **Current State**: Renamed to `src/EricksonLopez.Outbox.Storage.SqlServer/Scripts/Outbox_DDL.sql`.
  - **Impact**: Automated deployment pipelines referencing `01_Init_Outbox.sql` fail with file-not-found errors.
  - **Migration**: Update SQL Server deployment pipelines to execute `Outbox_DDL.sql`.
    ```sql
    -- Before: Executed src/EricksonLopez.Outbox.Storage.SqlServer/Scripts/01_Init_Outbox.sql

    -- After: Execute src/EricksonLopez.Outbox.Storage.SqlServer/Scripts/Outbox_DDL.sql
    ```

- **BC-017: Removal of Parameterless Constructor in `InMemoryOutboxStoreRepository`**
  - **Component**: `InMemoryOutboxStoreRepository` (`src/EricksonLopez.Outbox.Testing/InMemoryOutboxStoreRepository.cs`)
  - **Previous State**: `InMemoryOutboxStoreRepository` exposed a public parameterless constructor `public InMemoryOutboxStoreRepository()`.
  - **Current State**: Parameterless constructor removed in `2.0.0` in favor of `TimeProvider`-accepting constructor `public InMemoryOutboxStoreRepository(TimeProvider timeProvider)` (later defaulted to `TimeProvider? timeProvider = null` in `4.0.0`).
  - **Impact**: Unit tests calling `new InMemoryOutboxStoreRepository()` against `2.0.0`/`3.0.0` failed to compile (`CS7036`).
  - **Migration**: Pass `TimeProvider.System` (or a `FakeTimeProvider`) to `InMemoryOutboxStoreRepository`.
    ```csharp
    // Before
    var repo = new InMemoryOutboxStoreRepository();

    // After
    using System;
    using EricksonLopez.Outbox.Testing;

    var repo = new InMemoryOutboxStoreRepository(TimeProvider.System);
    ```

### Added
- **`EricksonLopez.Outbox.Storage.MongoDb`**: Native transactional document storage for MongoDB with `IClientSessionHandle` support, atomic state updates (`FindOneAndUpdate`), and NativeAOT safety (ADR-031).
- **`EricksonLopez.Outbox.Brokers.AzureEventHubs`**: High-throughput broker transport for Azure Event Hubs with zero-reflection payload streaming via `EventHubProducerClient` (ADR-034).
- **`EricksonLopez.Outbox.Aspire`**: Host application integration component for .NET Aspire automating OpenTelemetry metrics, tracing, and health checks (ADR-033).
- **`EricksonLopez.Outbox.Events` & `EricksonLopez.Outbox.Inbox.Events`**: First-class domain event and integration event transactional dispatch and idempotent consumption pipeline (`OutboxEventPublisher`, `IdempotentEventHandler<TEvent>`).
- **`EricksonLopez.Outbox.Inbox.AspNetCore`**: ASP.NET Core endpoint filter automating `Idempotency-Key` HTTP header handling and deduplication.
- **Stryker Mutation Matrix Quality Gate**: Parallel Stryker mutation testing workflow (`mutation-testing.yml`) and automated commit status validation gate (`scripts/verify-mutation-gate.js`).
- **Roslyn Analyzers Suite (`OUTBOX001`–`OUTBOX013`)**: Complete analyzer set and automated Code Fix Providers in the IDE.
- **Documentation Guides**: Added operational guides for Multi-Tenancy (`docs/multi-tenancy.md`), Error Sanitization (`docs/error-sanitization.md`), and Rate Limiting (`docs/rate-limiting.md`).
- **Architectural Decision Records**: Added ADR-031 through ADR-036.

### Fixed
- **Showcase Compilation & Synchronization**: Resolved `Result<T>` namespace ambiguity (`CS0104`) and synchronized progressive showcase endpoints in `Sample.OrderService`.
- **Analyzer ID Duplication**: Resolved diagnostic collision between `OUTBOX006` and `OUTBOX013`.
- **Comparative Analysis Docs**: Clarified built-in `CircuitBreakerState` with zero external Polly dependency.
- **Dead Zone & Payload Guards**: Documented `ArgumentOutOfRangeException`, `OutboxPayloadTooLargeException`, and `OutboxHeadersTooLargeException`.

## [1.0.0] - 2026-08-08

### Added
- Initial public release of `EricksonLopez.Outbox`.
- Core abstractions: `IOutbox`, `IOutboxTransactionContext`, `IBrokerPublisher`, `IOutboxRepository`, `IIdempotencyRepository`, `IDeadLetterRepository`.
- Dispatcher background service with Adaptive Polling, Exponential Backoff, and Dead Letter Queue.
- EF Core integration (`EricksonLopez.Outbox.EntityFrameworkCore`).
- Storage providers: PostgreSQL, SQL Server, MySQL, Oracle, SQLite (raw ADO.NET, no Dapper).
- Broker publishers: RabbitMQ, Kafka, Azure Service Bus, AWS SQS, Google Pub/Sub, NATS, Redis Streams.
- MassTransit integration (`EricksonLopez.Outbox.MassTransit`).
- Roslyn Source Generator (`EricksonLopez.Outbox.SourceGenerators`) for compile-time type mapping.
- Roslyn Analyzers (`EricksonLopez.Outbox.Analyzers`) with `OUTBOX001` and `OUTBOX002` diagnostics.
- NativeAOT compatibility: `IsAotCompatible=true` on core and storage packages; validated by dedicated CI smoke test.
- Strong Name Signing, Sigstore Provenance Attestation, and NuGet Trusted Publishing (OIDC) in the publish pipeline.
- **EventId 10011 (`InvalidDispatchResultDetected`)**: Source-generated `[LoggerMessage]` event when `IBrokerPublisher.PublishAsync` returns `default(DispatchResult)`.
- **`ExecuteDbWithRetryAsync` Exponential Backoff with Jitter**: Exponential backoff with ±25% random jitter via `Random.Shared`.
- **`PendingCountRefreshInterval`**: Configurable refresh interval on `OutboxDispatcherOptions` for `messaging.outbox.pending.messages`.
- **ADR-012 (`OutboxMessage` Evolution Strategy)**: Documented binary compatibility strategy for `OutboxMessage`.
- **Validator Hardening**: `OutboxDispatcherOptionsValidator` validates `PendingCountRefreshInterval`, `DbRetryMaxAttempts`, and `DbRetryBaseDelayMs` at startup.

### Changed
- **`MaxDegreeOfParallelism` Clarification**: Documented v1.0 behavior on `OutboxDispatcherOptions`.
- **`xunit.runner.visualstudio` Package Visibility**: Added `PrivateAssets="all"` to prevent test runner leakage.
- **`PackageValidationBaselineVersion` Activation Guide**: Added step-by-step documentation in `Directory.Build.props`.
- **DLQ Failure Behavior (`OutboxChannel.HandleFailureAsync`)**: Set `isDeadLetterFinal` to `true` to prevent infinite polling loops when DLQ insert fails.
- **Source Generator XML Documentation**: Clarified `UseGeneratedTypes(JsonSerializerContext)` usage.
- **Zero-Allocation Log Path (`OutboxChannel`)**: Replaced inline `LogWarning` with `[LoggerMessage]` `OutboxLogMessages.InvalidDispatchResultDetected`.
- **`OutboxMessageBuilder.StoreAsync` Pool Cleanup**: Ensured `Dispose()` returns pooled `ArrayPool<byte>` arrays before throwing on missing transaction.

### Fixed
- **Cancellation Handling (`RetryDispatcherInterceptor`)**: Returned `DispatchResult.FailAndRetry(ex, incrementRetryCount: false)` during rolling shutdown cancellation instead of dead-lettering.
- **`IInboxIdempotencyChecker.ShouldSkipAsync` Consumer Isolation**: Added `consumerId` parameter defaulting to `OutboxConstants.DispatcherConsumerId`.
- **Configurable Reclaim Batch Limit (`PostgreSqlOutboxRepository.ReclaimStaleMessagesAsync`)**: Parameterized `LIMIT @ReclaimLimit` via `OutboxRuntimeOptions.ReclaimBatchLimit`.
- **Source Generator Missing Attribute Diagnostic (`OUTBOXSG003`)**: Emitted compile-time warning when zero `[OutboxMessage]` types are found.
- **Single Elapsed Timestamp Computation (`OutboxChannel.ProcessMessage`)**: Computed elapsed `TimeSpan` once for both metrics and logs.
- **DLQ Infinite Polling Loop Prevention (`OutboxChannel.HandleFailureAsync`)**: Ensured outbox rows transition to `state = 4` (`DeadLettered`) even if DLQ insert fails.
- **Deterministic Source Generator Hash (`OutboxTypeMappingGenerator`)**: Replaced `string.GetHashCode()` with deterministic `GetDeterministicHash`.
- **Source Generator JSON Context Template (`OutboxJsonContext.g.cs`)**: Standardized `OutboxGeneratedJsonContext` template guidance.

[Unreleased]: https://github.com/ericksonlopezf/dotnet-outbox/compare/v4.0.0...HEAD
[4.0.0]: https://github.com/ericksonlopezf/dotnet-outbox/compare/v3.0.0...v4.0.0
[3.0.0]: https://github.com/ericksonlopezf/dotnet-outbox/compare/v2.0.0...v3.0.0
[2.0.0]: https://github.com/ericksonlopezf/dotnet-outbox/compare/v1.0.0...v2.0.0
[1.0.0]: https://github.com/ericksonlopezf/dotnet-outbox/releases/tag/v1.0.0
