<!-- Copyright © Erickson Lopez. MIT License. -->

# NuGet Packages and Versioning

The `EricksonLopez.Outbox` library ecosystem is distributed as a suite of cohesive
NuGet packages. Consumers pick only the packages they need.

---

## 1. Produced Packages

The following 44 packages are produced by the monorepo. All are packed and published
by the `publish.yml` workflow. Packability is implicit for `src/` projects — only
test/benchmark projects set `<IsPackable>false</IsPackable>`.

| Package ID | Source Project | Target Frameworks | Description |
|---|---|---|---|
| `EricksonLopez.Outbox` | `src/EricksonLopez.Outbox/` | `net10.0` | Core engine, dispatcher background service, retry pipeline, and CloudEvents v1.0 envelope |
| `EricksonLopez.Outbox.Abstractions` | `src/EricksonLopez.Outbox.Abstractions/` | `net10.0` | Foundational client & SPI contracts (`IOutbox`, `IOutboxRepository`, `OutboxMessage`, `OutboxMessageMetadata`) |
| `EricksonLopez.Outbox.Testing` | `src/EricksonLopez.Outbox.Testing/` | `net10.0` | Zero-mock test doubles (`InMemoryOutboxStore`, `FakeOutboxRepository`, `FakeBrokerPublisher`, fluent assertions) |
| `EricksonLopez.Outbox.OpenTelemetry` | `src/EricksonLopez.Outbox.OpenTelemetry/` | `net10.0` | W3C `traceparent`/`tracestate`/`baggage` distributed trace propagator (`OutboxW3CTracePropagator`) |
| `EricksonLopez.Inbox` | `src/EricksonLopez.Inbox/` | `net10.0` | Standalone two-phase consumer idempotency and message deduplication engine |
| `EricksonLopez.Inbox.Abstractions` | `src/EricksonLopez.Inbox.Abstractions/` | `net10.0` | Foundational contracts for two-phase lease-fenced consumer idempotency and inbox DLQ |
| `EricksonLopez.Inbox.Events` | `src/EricksonLopez.Inbox.Events/` | `net10.0` | Idempotent event handler pipeline integration (`IdempotentEventHandler<TEvent>`) |
| `EricksonLopez.Inbox.AspNetCore` | `src/EricksonLopez.Inbox.AspNetCore/` | `net10.0` | ASP.NET Core endpoint filter for HTTP `Idempotency-Key` headers (`409 Conflict` in-flight guard) |
| `EricksonLopez.Inbox.PostgreSql` | `src/EricksonLopez.Inbox.PostgreSql/` | `net10.0` | PostgreSQL RLS-aware two-phase Inbox & DLQ store (`Npgsql`) |
| `EricksonLopez.Inbox.SqlServer` | `src/EricksonLopez.Inbox.SqlServer/` | `net10.0` | SQL Server two-phase Inbox store (`Microsoft.Data.SqlClient`) |
| `EricksonLopez.Inbox.MySql` | `src/EricksonLopez.Inbox.MySql/` | `net10.0` | MySQL two-phase Inbox store (`MySqlConnector`) |
| `EricksonLopez.Inbox.MariaDb` | `src/EricksonLopez.Inbox.MariaDb/` | `net10.0` | MariaDB two-phase Inbox store (`MySqlConnector`) |
| `EricksonLopez.Inbox.Oracle` | `src/EricksonLopez.Inbox.Oracle/` | `net10.0` | Oracle Database two-phase Inbox store (`Oracle.ManagedDataAccess.Core`) |
| `EricksonLopez.Inbox.Sqlite` | `src/EricksonLopez.Inbox.Sqlite/` | `net10.0` | SQLite two-phase Inbox store (`Microsoft.Data.Sqlite`) |
| `EricksonLopez.Inbox.EntityFrameworkCore` | `src/EricksonLopez.Inbox.EntityFrameworkCore/` | `net10.0` | Entity Framework Core two-phase Inbox store (`DbContext` integration) |
| `EricksonLopez.Outbox.Events` | `src/EricksonLopez.Outbox.Events/` | `net10.0` | Integration with `EricksonLopez.Events` (`OutboxEventPublisher` and CloudEvents bridge) |
| `EricksonLopez.Outbox.EntityFrameworkCore` | `src/EricksonLopez.Outbox.EntityFrameworkCore/` | `net10.0` | EF Core `DbContext` integration, model builder extensions, and EF-backed repositories |
| `EricksonLopez.Outbox.MassTransit` | `src/EricksonLopez.Outbox.MassTransit/` | `net10.0` | MassTransit `IBrokerPublisher` adapter and `InboxIdempotencyFilter` |
| `EricksonLopez.Outbox.Mediator` | `src/EricksonLopez.Outbox.Mediator/` | `net10.0` | High-performance NativeAOT source-generated mediator adapter |
| `EricksonLopez.Outbox.MediatR` | `src/EricksonLopez.Outbox.MediatR/` | `net10.0` | Legacy MediatR adapter (deprecated in favor of Mediator, see ADR-036) |
| `EricksonLopez.Outbox.NServiceBus` | `src/EricksonLopez.Outbox.NServiceBus/` | `net10.0` | NServiceBus outgoing pipeline behavior and feature integration |
| `EricksonLopez.Outbox.Rebus` | `src/EricksonLopez.Outbox.Rebus/` | `net10.0` | Rebus outgoing pipeline step and decorator integration |
| `EricksonLopez.Outbox.Brighter` | `src/EricksonLopez.Outbox.Brighter/` | `net10.0` | Paramore.Brighter message producer adapter |
| `EricksonLopez.Outbox.Dapr` | `src/EricksonLopez.Outbox.Dapr/` | `net10.0` | Dapr Pub/Sub Cloud-Native broker adapter |
| `EricksonLopez.Outbox.Serialization.Protobuf` | `src/EricksonLopez.Outbox.Serialization.Protobuf/` | `net10.0` | Ultra-fast binary serializer using protobuf-net |
| `EricksonLopez.Outbox.Serialization.MessagePack` | `src/EricksonLopez.Outbox.Serialization.MessagePack/` | `net10.0` | Binary serializer using MessagePack-CSharp with optional LZ4 |
| `EricksonLopez.Outbox.Storage.PostgreSql` | `src/EricksonLopez.Outbox.Storage.PostgreSql/` | `net10.0` | Raw ADO.NET `IOutboxRepository` for PostgreSQL (Npgsql) |
| `EricksonLopez.Outbox.Storage.SqlServer` | `src/EricksonLopez.Outbox.Storage.SqlServer/` | `net10.0` | Raw ADO.NET `IOutboxRepository` for SQL Server (Microsoft.Data.SqlClient) |
| `EricksonLopez.Outbox.Storage.MySql` | `src/EricksonLopez.Outbox.Storage.MySql/` | `net10.0` | Raw ADO.NET `IOutboxRepository` for MySQL (MySqlConnector) |
| `EricksonLopez.Outbox.Storage.MariaDb` | `src/EricksonLopez.Outbox.Storage.MariaDb/` | `net10.0` | Raw ADO.NET `IOutboxRepository` for MariaDB (MySqlConnector) |
| `EricksonLopez.Outbox.Storage.Oracle` | `src/EricksonLopez.Outbox.Storage.Oracle/` | `net10.0` | Raw ADO.NET `IOutboxRepository` for Oracle (Oracle.ManagedDataAccess.Core) |
| `EricksonLopez.Outbox.Storage.Sqlite` | `src/EricksonLopez.Outbox.Storage.Sqlite/` | `net10.0` | Raw ADO.NET `IOutboxRepository` for SQLite (Microsoft.Data.Sqlite) |
| `EricksonLopez.Outbox.Storage.MongoDb` | `src/EricksonLopez.Outbox.Storage.MongoDb/` | `net10.0` | Transactional `IOutboxRepository` for MongoDB (MongoDB.Driver) |
| `EricksonLopez.Outbox.Brokers.RabbitMQ` | `src/EricksonLopez.Outbox.Brokers.RabbitMQ/` | `net10.0` | `IBrokerPublisher` for RabbitMQ |
| `EricksonLopez.Outbox.Brokers.Kafka` | `src/EricksonLopez.Outbox.Brokers.Kafka/` | `net10.0` | `IBrokerPublisher` for Apache Kafka |
| `EricksonLopez.Outbox.Brokers.AzureServiceBus` | `src/EricksonLopez.Outbox.Brokers.AzureServiceBus/` | `net10.0` | `IBrokerPublisher` for Azure Service Bus |
| `EricksonLopez.Outbox.Brokers.AzureEventHubs` | `src/EricksonLopez.Outbox.Brokers.AzureEventHubs/` | `net10.0` | `IBrokerPublisher` for Azure Event Hubs |
| `EricksonLopez.Outbox.Brokers.AwsSqs` | `src/EricksonLopez.Outbox.Brokers.AwsSqs/` | `net10.0` | `IBrokerPublisher` for AWS SQS |
| `EricksonLopez.Outbox.Brokers.GooglePubSub` | `src/EricksonLopez.Outbox.Brokers.GooglePubSub/` | `net10.0` | `IBrokerPublisher` for Google Cloud Pub/Sub |
| `EricksonLopez.Outbox.Brokers.Nats` | `src/EricksonLopez.Outbox.Brokers.Nats/` | `net10.0` | `IBrokerPublisher` for NATS |
| `EricksonLopez.Outbox.Brokers.RedisStreams` | `src/EricksonLopez.Outbox.Brokers.RedisStreams/` | `net10.0` | `IBrokerPublisher` for Redis Streams |
| `EricksonLopez.Outbox.Aspire` | `src/EricksonLopez.Outbox.Aspire/` | `net10.0` | .NET Aspire host component integration for telemetry and health checks |
| `EricksonLopez.Outbox.Analyzers` | `src/EricksonLopez.Outbox.Analyzers/` | `netstandard2.0` | Roslyn analyzers (OUTBOX001-OUTBOX013) — dev-time only |
| `EricksonLopez.Outbox.SourceGenerators` | `src/EricksonLopez.Outbox.SourceGenerators/` | `netstandard2.0` | Incremental source generator (`OutboxTypeMappingGenerator`) |

---

## 2. Central Package Management (CPM)

All version pins are centralized in `Directory.Packages.props`
(`<ManagePackageVersionsCentrally>true</ManagePackageVersionsCentrally>`).
Individual `.csproj` files reference packages **without versions** — the version
is always resolved from `Directory.Packages.props`.

### Key Pinned Versions

| Category | Package | Version |
|---|---|---|
| Framework | `Microsoft.Extensions.Hosting.Abstractions` | `10.0.12` |
| Framework | `Microsoft.Extensions.DependencyInjection.Abstractions` | `10.0.16` |
| Framework | `Microsoft.Extensions.Logging` | `10.0.12` |
| ORM | `Microsoft.EntityFrameworkCore` | `10.0.12` |
| ORM | `Microsoft.EntityFrameworkCore.Relational` | `10.0.12` |
| Database | `Npgsql` | `10.0.3` |
| Database | `Microsoft.Data.SqlClient` | `7.1.0` |
| Database | `Microsoft.Data.Sqlite` | `11.0.1` |
| Database | `MySqlConnector` | `2.6.2` |
| Database | `Oracle.ManagedDataAccess.Core` | `23.26.401` |
| Database | `MongoDB.Driver` | `3.12.0` |
| Broker | `RabbitMQ.Client` | `7.3.1` |
| Broker | `Confluent.Kafka` | `2.16.0` |
| Broker | `Azure.Messaging.ServiceBus` | `7.21.0` |
| Broker | `Azure.Messaging.EventHubs` | `5.12.2` |
| Broker | `AWSSDK.SQS` | `4.1.100.2` |
| Broker | `Google.Cloud.PubSub.V1` | `3.40.0` |
| Broker | `NATS.Client.Core` | `3.4.1` |
| Broker | `StackExchange.Redis` | `3.3.1` |
| Broker | `MassTransit` | `9.2.2` |
| Mediator | `EricksonLopez.Mediator` | `3.0.0` |
| Events | `EricksonLopez.Events.Contracts` | `3.0.0` |
| Serializer | `protobuf-net` | `3.4.68` |
| Serializer | `MessagePack` | `3.1.10` |
| Roslyn | `Microsoft.CodeAnalysis.CSharp` | `5.9.0` |
| Build | `Microsoft.SourceLink.GitHub` | `11.0.101` |
| Testing | `AwesomeAssertions` | `9.6.0` |
| Testing | `xunit` | `2.9.3` |
| Testing | `Testcontainers` | `4.15.0` |
| Benchmarks | `BenchmarkDotNet` | `0.15.8` |

---

## 3. Semantic Versioning

The project adheres to **Semantic Versioning 2.0** (SemVer).

- The base version is managed in `Directory.Build.props` via `<VersionPrefix>` (current: `4.0.0`).
- A git tag `vX.Y.Z` triggers the publish workflow.
- Pre-releases are detected automatically: if the resolved version string contains
  a hyphen (e.g., `1.0.0-preview.1`), the GitHub Release is marked as pre-release
  and the NuGet package is published with the pre-release suffix.

The **Release Please** workflow (`release-please.yml`) manages version bumping automatically
based on **Conventional Commits** (`feat:`, `fix:`, `feat!:` for breaking changes, etc.).
It reads and writes `.release-please-manifest.json` and `.release-please-config.json`.

> [!IMPORTANT]
> Release Please tracks the published baseline in `.release-please-manifest.json` (`4.0.0`, with all `44` packages published to NuGet.org at `4.0.0`), matching `<VersionPrefix>4.0.0</VersionPrefix>` in `Directory.Build.props`.
>
> **Enabling `Microsoft.DotNet.ApiCompat` validation for `4.0.x` maintenance releases**:
> 1. Confirm all target packages resolve cleanly on NuGet.org at `4.0.0`.
> 2. Uncomment `<PackageValidationBaselineVersion>` in `Directory.Build.props` and set it to `4.0.0`:
>    `<PackageValidationBaselineVersion>4.0.0</PackageValidationBaselineVersion>`
> 3. Commit and push so `Microsoft.DotNet.ApiCompat` automatically validates backwards-compatibility on every build.
>
> See the step-by-step guide inside `Directory.Build.props` for full context.

---

## 4. Supply Chain Security

| Mechanism | Detail |
|---|---|
| **Strong Name Signing** | `EricksonLopez.snk` (`596` bytes) is committed at the repository root (`PublicKeyToken=f3a287785b2818a1`). `Directory.Build.props` uses `<SignAssembly>true</SignAssembly>` with `<PublicSign>true</PublicSign>` by default on local/PR builds; `publish.yml` explicitly sets `PublicSign=false` during release builds (and optionally writes `SNK_KEY` if configured). |
| **OIDC Trusted Publishing** | The `publish.yml` workflow uses SHA-pinned `NuGet/login@v1.2.0` (`8d196754b4036150537f80ac539e15c2f1028841`) with OIDC (no static API key). The `NUGET_API_KEY` secret does **not** exist in this repository. |
| **Sigstore Attestation** | Every `.nupkg` and `.snupkg` receives a Sigstore provenance attestation via SHA-pinned `actions/attest-build-provenance@v4.2.2` (`4d101475d8b20a2381f78447822ac1eab6504dd8`). |
| **Package Validation** | `<EnablePackageValidation>true</EnablePackageValidation>` in `Directory.Build.props` catches breaking API surface changes between package versions. |
| **NuGet Audit** | `NuGetAudit=true` with `NuGetAuditMode=all` and `NuGetAuditLevel=low` — any CVE in any dependency (including transitive) fails the build. |

---

## 5. Symbol Packages

Symbol packages (`.snupkg`) are produced alongside `.nupkg` for all packable projects:

```xml
<IncludeSymbols>true</IncludeSymbols>
<SymbolPackageFormat>snupkg</SymbolPackageFormat>
```

This enables step-through debugging directly from consumer projects via the
NuGet.org symbol server, without requiring the consumer to reference the source repository.
