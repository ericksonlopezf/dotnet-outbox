<!-- Copyright © Erickson Lopez. MIT License. -->

# Repository Inventory (v4.0.0)

This document provides a comprehensive inventory of all 88 projects (`44` production NuGet packages in `src/`, `42` test projects in `tests/`, `1` benchmark suite in `benchmarks/`, and `1` reference application in `samples/`), target frameworks, package classifications, and quality gates in the `dotnet-outbox` repository.

---

## 1. Production Packages (`src/` — 44 Packages)

### 1.1. Core Outbox & Testing (4 projects)

| Project | Target Framework(s) | Description | Classification |
| :--- | :--- | :--- | :--- |
| `EricksonLopez.Outbox.Abstractions` | `net10.0` | Zero-dependency contracts (`IOutbox`, `OutboxMessage` with `FencingToken`, `IOutboxRepository`, `IOutboxTransactionContext`) | **Core Library** |
| `EricksonLopez.Outbox` | `net10.0` | Core transactional outbox engine, background dispatcher, active lease renewal, retry pipeline, diagnostics | **Core Library** |
| `EricksonLopez.Outbox.Testing` | `net10.0` | Fenced in-memory outbox repository, fake broker publishers, and fluent test assertions | **Testing Library** |
| `EricksonLopez.Outbox.Events` | `net10.0` | Domain & integration events integration with `EricksonLopez.Events.Contracts` (`OutboxEventPublisher`) and `EricksonLopez.Events.CloudEvents` (`OutboxCloudEventExtensions`) | **Core Library** |

### 1.2. Unified Two-Phase Consumer Inbox Family (11 projects)

| Project | Target Framework(s) | Description | Classification |
| :--- | :--- | :--- | :--- |
| `EricksonLopez.Inbox.Abstractions` | `net10.0` | Two-phase lease-fenced consumer idempotency contracts (`IInboxStore`, `InboxClaimResult`, `IInboxTransactionContext`) | **Core Library** |
| `EricksonLopez.Inbox` | `net10.0` | Consumer deduplication engine, two-phase `DefaultInboxConsumerFilter`, `InMemoryInboxStore`, and cleanup service | **Core Library** |
| `EricksonLopez.Inbox.AspNetCore` | `net10.0` | ASP.NET Core `Idempotency-Key` HTTP endpoint filter with `409 Conflict` concurrent-execution protection | **Infrastructure** |
| `EricksonLopez.Inbox.Events` | `net10.0` | Two-phase idempotent event handling pipeline (`IdempotentEventHandler<TEvent>`) | **Core Library** |
| `EricksonLopez.Inbox.PostgreSql` | `net10.0` | PostgreSQL RLS-aware two-phase consumer Inbox and DLQ store (`Npgsql`) | **Infrastructure** |
| `EricksonLopez.Inbox.SqlServer` | `net10.0` | SQL Server native two-phase consumer Inbox store (`Microsoft.Data.SqlClient`) | **Infrastructure** |
| `EricksonLopez.Inbox.MySql` | `net10.0` | MySQL native two-phase consumer Inbox store (`MySqlConnector`) | **Infrastructure** |
| `EricksonLopez.Inbox.MariaDb` | `net10.0` | MariaDB native two-phase consumer Inbox store (`MySqlConnector`) | **Infrastructure** |
| `EricksonLopez.Inbox.Oracle` | `net10.0` | Oracle Database native two-phase consumer Inbox store (`Oracle.ManagedDataAccess.Core`) | **Infrastructure** |
| `EricksonLopez.Inbox.Sqlite` | `net10.0` | SQLite native two-phase consumer Inbox store (`Microsoft.Data.Sqlite`) | **Infrastructure** |
| `EricksonLopez.Inbox.EntityFrameworkCore` | `net10.0` | Entity Framework Core two-phase consumer Inbox store (`DbContext` integration, non-AOT) | **Infrastructure** |

### 1.3. Outbox Storage Providers (8 projects — Zero Inbox Coupling)

| Project | Target Framework(s) | Underlying Technology | Classification |
| :--- | :--- | :--- | :--- |
| `EricksonLopez.Outbox.Storage.PostgreSql` | `net10.0` | Npgsql / PostgreSQL raw ADO.NET with `SKIP LOCKED`, `fencing_token`, RLS, and `RenewLeaseAsync` | **Infrastructure** |
| `EricksonLopez.Outbox.Storage.SqlServer` | `net10.0` | Microsoft.Data.SqlClient / SQL Server with `ROWLOCK, READPAST`, `fencing_token`, and `RenewLeaseAsync` | **Infrastructure** |
| `EricksonLopez.Outbox.Storage.Sqlite` | `net10.0` | Microsoft.Data.Sqlite / SQLite with `fencing_token` and `RenewLeaseAsync` | **Infrastructure** |
| `EricksonLopez.Outbox.Storage.MySql` | `net10.0` | MySqlConnector / MySQL with `FOR UPDATE SKIP LOCKED`, `fencing_token`, and `RenewLeaseAsync` | **Infrastructure** |
| `EricksonLopez.Outbox.Storage.MariaDb` | `net10.0` | MySqlConnector / MariaDB with `SKIP LOCKED`, `fencing_token`, and `RenewLeaseAsync` | **Infrastructure** |
| `EricksonLopez.Outbox.Storage.Oracle` | `net10.0` | Oracle.ManagedDataAccess.Core / Oracle Database with `fencing_token` and `RenewLeaseAsync` | **Infrastructure** |
| `EricksonLopez.Outbox.Storage.MongoDb` | `net10.0` | MongoDB.Driver / Transactional Document Outbox with `fencing_token` and `RenewLeaseAsync` | **Infrastructure** |
| `EricksonLopez.Outbox.EntityFrameworkCore` | `net10.0` | Microsoft.EntityFrameworkCore generic relational provider (non-AOT) | **Infrastructure** |

### 1.4. Physical Broker Publishers (8 projects — Tenant Routing Enabled)

| Project | Target Framework(s) | Client Driver | Classification |
| :--- | :--- | :--- | :--- |
| `EricksonLopez.Outbox.Brokers.RabbitMQ` | `net10.0` | `RabbitMQ.Client` 7.x | **Infrastructure** |
| `EricksonLopez.Outbox.Brokers.Kafka` | `net10.0` | `Confluent.Kafka` 2.x | **Infrastructure** |
| `EricksonLopez.Outbox.Brokers.AzureServiceBus` | `net10.0` | `Azure.Messaging.ServiceBus` 7.x | **Infrastructure** |
| `EricksonLopez.Outbox.Brokers.AzureEventHubs` | `net10.0` | `Azure.Messaging.EventHubs` 5.x | **Infrastructure** |
| `EricksonLopez.Outbox.Brokers.AwsSqs` | `net10.0` | `AWSSDK.SQS` 4.x | **Infrastructure** |
| `EricksonLopez.Outbox.Brokers.GooglePubSub` | `net10.0` | `Google.Cloud.PubSub.V1` 3.x | **Infrastructure** |
| `EricksonLopez.Outbox.Brokers.Nats` | `net10.0` | `NATS.Client.Core` / JetStream | **Infrastructure** |
| `EricksonLopez.Outbox.Brokers.RedisStreams` | `net10.0` | `StackExchange.Redis` 3.x | **Infrastructure** |

### 1.5. Enterprise Bridges, Observability, Serialization & Roslyn Tooling (13 projects)

| Project | Target Framework(s) | Integration Target | Classification |
| :--- | :--- | :--- | :--- |
| `EricksonLopez.Outbox.MassTransit` | `net10.0` | MassTransit 9.x (`MassTransitBrokerPublisher`, two-phase `InboxIdempotencyFilter`) | **Infrastructure** |
| `EricksonLopez.Outbox.Mediator` | `net10.0` | `EricksonLopez.Mediator` NativeAOT mediator | **Infrastructure** |
| `EricksonLopez.Outbox.MediatR` | `net10.0` | MediatR 14.x optional non-AOT notification publisher (ADR-036) | **Infrastructure** |
| `EricksonLopez.Outbox.NServiceBus` | `net10.0` | NServiceBus 9.x pipeline behavior | **Infrastructure** |
| `EricksonLopez.Outbox.Rebus` | `net10.0` | Rebus 8.x outgoing pipeline step | **Infrastructure** |
| `EricksonLopez.Outbox.Brighter` | `net10.0` | Paramore.Brighter 10.x producer adapter | **Infrastructure** |
| `EricksonLopez.Outbox.Dapr` | `net10.0` | Dapr 1.18+ Pub/Sub component integration | **Infrastructure** |
| `EricksonLopez.Outbox.Aspire` | `net10.0` | .NET Aspire hosting, health checks, and telemetry | **Infrastructure** |
| `EricksonLopez.Outbox.OpenTelemetry` | `net10.0` | W3C `traceparent` / `tracestate` trace propagator (`OutboxW3CTracePropagator`) | **Infrastructure** |
| `EricksonLopez.Outbox.Serialization.MessagePack` | `net10.0` | MessagePack binary serializer | **Infrastructure** |
| `EricksonLopez.Outbox.Serialization.Protobuf` | `net10.0` | Protocol Buffers (`protobuf-net`) binary serializer | **Infrastructure** |
| `EricksonLopez.Outbox.Analyzers` | `netstandard2.0` | Roslyn Diagnostics & CodeFixes (`OUTBOX001` to `OUTBOX013`) | **Compiler Tooling** |
| `EricksonLopez.Outbox.SourceGenerators` | `netstandard2.0` | Roslyn `IIncrementalGenerator` for `[OutboxMessage]` | **Compiler Tooling** |

---

## 2. Quality & Security Gates

| Tool | Configuration | Enforcement |
| :--- | :--- | :--- |
| **Code Coverage** | `coverlet.runsettings` | Line Coverage ≥ 90%, Branch Coverage ≥ 80% |
| **Mutation Testing** | `mutation-testing.yml` + 44 Stryker configs | Break Gate < 95%, Low Threshold ≥ 98%, High Target = 100% |
| **Benchmark Regression Gate** | `benchmark-regression-gate.yml` + `scripts/verify-benchmark-gate.ps1` | Zero heap allocations (0 B invariant), <5% latency regression |
| **Repository Compliance Gate** | `repo-compliance.yml` + `scripts/verify-compliance.ps1` | Enforces ADR registry, license headers, zero `[Obsolete]`, 1-type-per-file, and 44-package parity |
| **Release Mutation Gate** | `scripts/verify-mutation-gate.js` | Enforces 95% threshold before packaging & release |
| **Roslyn Analyzers** | `EricksonLopez.Outbox.Analyzers` | Build-time diagnostics (`OUTBOX001`–`OUTBOX013`) |
| **Native AOT Validation** | `IsAotCompatible=true`, `PublishAot=true`, `TrimmerSingleWarn=false` | Zero trim warnings, dedicated CI smoke test |
| **Strong Naming** | `EricksonLopez.snk` | All shipped assemblies signed for OSS binary identity |
| **Provenance & Attestation** | Sigstore (`actions/attest-build-provenance@v2`) + OIDC (`NuGet/login@v1`) | Cryptographic build provenance & keyless publishing |
