# EricksonLopez.Outbox

High-performance, zero-allocation, NativeAOT-ready Transactional Outbox and Idempotent Inbox ecosystem for modern .NET.

[![CI](https://img.shields.io/github/actions/workflow/status/ericksonlopezf/dotnet-outbox/ci.yml?branch=main&style=for-the-badge&logo=githubactions&logoColor=white&label=CI)](https://github.com/ericksonlopezf/dotnet-outbox/actions)
[![Coverage](https://img.shields.io/codecov/c/github/ericksonlopezf/dotnet-outbox?style=for-the-badge&logo=codecov&logoColor=white)](https://codecov.io/gh/ericksonlopezf/dotnet-outbox)
[![Quality Gate](https://img.shields.io/sonar/quality_gate/ericksonlopezf_dotnet-outbox?server=https%3A%2F%2Fsonarcloud.io&style=for-the-badge&logo=sonarcloud&logoColor=white)](https://sonarcloud.io/summary/new_code?id=ericksonlopezf_dotnet-outbox)
[![Mutation Score](https://img.shields.io/badge/Mutation_Score-100.00%25-brightgreen?style=for-the-badge&logo=stryker&logoColor=white)](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/quality-gates.md)
[![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox?style=for-the-badge&logo=nuget&logoColor=white&color=512BD4)](https://www.nuget.org/packages/EricksonLopez.Outbox)
[![NuGet Downloads](https://img.shields.io/nuget/dt/EricksonLopez.Outbox?style=for-the-badge&logo=nuget&logoColor=white&color=004880)](https://www.nuget.org/packages/EricksonLopez.Outbox)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=for-the-badge)](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/LICENSE)
[![.NET](https://img.shields.io/badge/.NET_10_LTS-512BD4?style=for-the-badge&logo=dotnet&logoColor=white)](https://dotnet.microsoft.com)
[![NativeAOT](https://img.shields.io/badge/NativeAOT-Compatible-brightgreen?style=for-the-badge)](https://learn.microsoft.com/en-us/dotnet/core/deploying/native-aot)

---

`EricksonLopez.Outbox` implements the **Transactional Outbox** and **Idempotent Inbox** patterns for **.NET 10 LTS** (`net10.0`). Engineered for zero heap allocations on the hot path, NativeAOT compilation, and strict compile-time safety via Roslyn Analyzers, it completely eliminates the _Dual-Write Problem_ and guarantees resilient _At-Least-Once Delivery_ across heterogeneous databases and message brokers without distributed transactions.

---

## Table of Contents

- [What Problem It Solves](#-what-problem-it-solves)
- [Key Features](#-key-features)
- [Ecosystem](#-ecosystem)
- [Documentation](#-documentation)
  - [Step-by-Step Interactive Showcase (Levels 00 to 13)](#-step-by-step-interactive-showcase-levels-00-to-13)
  - [Technical Reference & Architecture Guides](#-technical-reference--architecture-guides)
- [Installation](#-installation)
- [Quick Start](#-quick-start)
- [Core Use Cases](#-core-use-cases)
- [Configuration & Integrations](#-configuration--integrations)
  - [ASP.NET Core & Minimal APIs](#aspnet-core--minimal-apis)
  - [OpenTelemetry & Diagnostics](#opentelemetry--diagnostics)
  - [.NET Aspire Cloud-Native Component](#net-aspire-cloud-native-component)
  - [NativeAOT JSON Serialization Context](#nativeaot-json-serialization-context)
  - [Roslyn Diagnostic Analyzers](#roslyn-diagnostic-analyzers)
- [Testing & Quality](#-testing--quality)
- [Performance Benchmarks](#-performance-benchmarks)
- [Compatibility & Technical Matrix](#-compatibility--technical-matrix)
  - [.NET Support Policy](#net-support-policy)
  - [Package Compatibility Matrix](#package-compatibility-matrix)
  - [Storage Providers Matrix](#storage-providers-matrix)
  - [Message Brokers Matrix](#message-brokers-matrix)
- [Architecture & Design Principles](#-architecture--design-principles)
  - [System Architecture & Data Flow](#system-architecture--data-flow)
  - [Message Lifecycle State Machine](#message-lifecycle-state-machine)
  - [Sequential Dispatch Pipeline](#sequential-dispatch-pipeline)
  - [Architectural Boundaries & Non-Goals](#architectural-boundaries--non-goals)
- [Best Practices & Anti-Patterns](#-best-practices--anti-patterns)
- [Troubleshooting & Common Pitfalls](#-troubleshooting--common-pitfalls)
- [Part of the EricksonLopez Ecosystem](#-part-of-the-ericksonlopez-ecosystem)
- [Contributing](#-contributing)
- [License](#-license)

---

## 🎯 What Problem It Solves

### The Perils of Traditional Messaging

In distributed architectures, persisting domain state changes while publishing messages to an external broker (e.g., RabbitMQ, Apache Kafka, Azure Service Bus) introduces severe failure modes:

1. **The Dual-Write Problem**: Updating a relational database and publishing an event to a broker over two distinct network calls cannot be atomically coordinated without heavy, unscalable Two-Phase Commit (2PC) distributed transactions. If the database transaction commits but the network drop causes the broker publish to fail, downstream microservices become permanently desynchronized. Conversely, publishing first risks broadcasting phantom events if the subsequent database commit aborts.
2. **At-Least-Once Delivery Duplicates**: Network partitions, transient client disconnects, and retry policies inevitably produce duplicate message deliveries at the consumer. Without a deterministic, thread-safe deduplication mechanism, consumers re-execute non-idempotent operations (e.g., duplicate payments, redundant inventory deductions).
3. **Allocation & Reflection Overhead in Traditional Outbox Libraries**: Legacy outbox implementations rely on runtime Reflection (`MakeGenericType`, `Activator.CreateInstance`), heavyweight ORM Change Trackers (`DbContext.SaveChanges`), and synchronous thread-pool blocking. This creates substantial Gen 0/1/2 GC pressure, thread starvation, and prevents compilation with **NativeAOT**.
4. **Head-of-Line Blocking & Poison Messages**: Unhandled poison messages often block dispatch workers indefinitely, starving healthy messages and causing exponential message queue backlogs.

### How `EricksonLopez.Outbox` Solves This

- **Atomic Database Transactions**: Outbox messages are serialized and inserted into the database within the **exact same ACID transaction** as your business entities (`DbTransactionContext`, EF Core `IDbContextTransaction`, or native MongoDB sessions). If the transaction rolls back, the message never exists.
- **Optimistic Consumer Deduplication (Inbox)**: The standalone `EricksonLopez.Inbox` engine intercepts incoming messages and atomically registers unique message fingerprints (`INSERT ... ON CONFLICT DO NOTHING`), guaranteeing idempotent execution without locking.
- **Near-Zero-Allocation Hot Path**: Utilizes `sealed class OutboxMessageBuilder<T>` (with `ArrayPool<MetadataEntry>` buffer pooling and deterministic `Dispose()`, see [ADR-037](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/adr/037-outboxmessagebuilder-sealed-class-rationale.md)), `public sealed record OutboxMessage` (see [ADR-012](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/adr/012-outboxmessage-positional-ctor-breaking-change.md)), `[ThreadStatic] ArrayPoolBufferWriter<byte>`, and `ValueTask` across the entire pipeline for a minimal-allocation hot path (**448 B measured** in benchmarks — the `[ThreadStatic]` serialization buffer is fully amortized in steady-state; see [Benchmarks](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/benchmark-results.md)).
- **NativeAOT-First & Compile-Time Safety**: Zero runtime reflection. Type aliases are resolved in **~1.4 ns** via `FrozenDictionary`, and payload serialization is strictly handled by `System.Text.Json` Source Generators.
- **Adaptive Poller & Non-Blocking Bounded Channels**: Employs `System.Threading.Channels` with backpressure and adaptive polling (snaps to 0ms interval under load, backs off exponentially when idle) alongside database-native lock skipping (`SKIP LOCKED`, `READPAST`) for lock-free multi-pod horizontal scaling.
- **Dead-Letter Queue (DLQ) & Automated Stale Lease Recovery**: Poison messages are safely quarantined to `IDeadLetterRepository` without blocking healthy queues, while crashed instances are automatically recovered via `ReclaimStaleMessagesAsync`.

---

## ⚡ Key Features

- 🔒 **Guaranteed ACID Atomicity**: Integrates natively with ADO.NET (`DbTransaction`), Entity Framework Core, Dapper-free raw SQL pipelines, and MongoDB transactional sessions.
- ⚡ **Extreme Near-Zero-Allocation Throughput**: Optimized with `ReadOnlyMemory<T>`, `ValueTask`, array pooling, and pooled buffer builders, running **3.3× faster** with **73% less memory** than CAP and **99× faster** than NServiceBus (benchmarked with `BenchmarkDotNet v0.15.8`).
- 🌐 **NativeAOT Ready & Zero Reflection**: Full compatibility with Ahead-Of-Time (`PublishAot=true`) compilation and trim analyzers via Roslyn incremental source generators.
- 🔄 **At-Least-Once Delivery Guarantee**: End-to-end delivery resilience with exponential backoff retries, dead-letter queue isolation, and automatic stale lease recovery.
- 🏎️ **Adaptive Dispatcher & Parallel Channel Draining**: Backpressure-aware bounded channels (`System.Threading.Channels`) with multi-worker concurrent dispatching (`MaxDegreeOfParallelism`) and database lock-free polling (`SKIP LOCKED`).
- 📥 **Standalone Idempotent Inbox Engine**: Independent consumer deduplication library (`EricksonLopez.Inbox`) and HTTP `Idempotency-Key` endpoint filters for ASP.NET Core.
- 📊 **Native OpenTelemetry Observability**: Zero-allocation structured logging via `[LoggerMessage]`, standard W3C `TraceContext` propagation, and BCL `System.Diagnostics.Metrics`.
- 🛡️ **Compile-Time Roslyn Analyzers**: Ships with 13 custom analyzers (`OUTBOX001`–`OUTBOX013`) and automated CodeFix providers to prevent architectural anti-patterns in the IDE.
- 🔌 **Modular Ecosystem with 44 Packages**: Pluggable Outbox storage providers (8 SQL/NoSQL/ORM packages), physical broker publishers (8 transports), physically separated two-phase Inbox deduplication family (11 packages across 7 SQL/ORM engines, ASP.NET Core, and Events), dedicated `EricksonLopez.Outbox.Testing` harness, W3C OpenTelemetry trace propagation, binary serializers (Protobuf, MessagePack), and enterprise framework adapters (MassTransit, Mediator, MediatR, NServiceBus, Rebus, Brighter, Dapr, Aspire).

---

## 📦 Ecosystem

The `EricksonLopez.Outbox` & `EricksonLopez.Inbox` ecosystem is partitioned into 44 modular, fine-grained NuGet packages:

| Package | Version | Description |
|---|---|---|
| [`EricksonLopez.Outbox`](https://www.nuget.org/packages/EricksonLopez.Outbox) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox) | Core outbox engine, background dispatcher daemon, active lease renewal, and retry pipeline |
| [`EricksonLopez.Outbox.Abstractions`](https://www.nuget.org/packages/EricksonLopez.Outbox.Abstractions) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Abstractions?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Abstractions) | Pure zero-dependency contracts (`IOutbox`, `OutboxMessage`, `IOutboxRepository`, `IOutboxTransactionContext`) |
| [`EricksonLopez.Outbox.Testing`](https://www.nuget.org/packages/EricksonLopez.Outbox.Testing) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Testing?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Testing) | Developer test doubles, in-memory fenced outbox store, fake brokers, and fluent assertions |
| [`EricksonLopez.Inbox`](https://www.nuget.org/packages/EricksonLopez.Inbox) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Inbox?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Inbox) | Standalone two-phase consumer idempotency and message deduplication engine (`IInboxStore`) |
| [`EricksonLopez.Inbox.Abstractions`](https://www.nuget.org/packages/EricksonLopez.Inbox.Abstractions) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Inbox.Abstractions?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Inbox.Abstractions) | Two-phase lease-fenced consumer idempotency contracts (`IInboxStore`, `InboxClaimResult`, `IInboxTransactionContext`) |
| [`EricksonLopez.Inbox.AspNetCore`](https://www.nuget.org/packages/EricksonLopez.Inbox.AspNetCore) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Inbox.AspNetCore?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Inbox.AspNetCore) | ASP.NET Core HTTP `Idempotency-Key` endpoint filter with `409 Conflict` in-flight protection |
| [`EricksonLopez.Inbox.Events`](https://www.nuget.org/packages/EricksonLopez.Inbox.Events) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Inbox.Events?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Inbox.Events) | Two-phase idempotent event handler pipeline integration (`IdempotentEventHandler<TEvent>`) |
| [`EricksonLopez.Inbox.PostgreSql`](https://www.nuget.org/packages/EricksonLopez.Inbox.PostgreSql) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Inbox.PostgreSql?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Inbox.PostgreSql) | PostgreSQL Row-Level Security (RLS)-aware two-phase consumer Inbox & DLQ store (`Npgsql`) |
| [`EricksonLopez.Inbox.SqlServer`](https://www.nuget.org/packages/EricksonLopez.Inbox.SqlServer) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Inbox.SqlServer?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Inbox.SqlServer) | SQL Server native two-phase consumer Inbox store (`Microsoft.Data.SqlClient`) |
| [`EricksonLopez.Inbox.MySql`](https://www.nuget.org/packages/EricksonLopez.Inbox.MySql) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Inbox.MySql?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Inbox.MySql) | MySQL native two-phase consumer Inbox store (`MySqlConnector`) |
| [`EricksonLopez.Inbox.MariaDb`](https://www.nuget.org/packages/EricksonLopez.Inbox.MariaDb) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Inbox.MariaDb?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Inbox.MariaDb) | MariaDB native two-phase consumer Inbox store (`MySqlConnector`) |
| [`EricksonLopez.Inbox.Oracle`](https://www.nuget.org/packages/EricksonLopez.Inbox.Oracle) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Inbox.Oracle?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Inbox.Oracle) | Oracle Database native two-phase consumer Inbox store (`Oracle.ManagedDataAccess.Core`) |
| [`EricksonLopez.Inbox.Sqlite`](https://www.nuget.org/packages/EricksonLopez.Inbox.Sqlite) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Inbox.Sqlite?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Inbox.Sqlite) | SQLite native two-phase consumer Inbox store (`Microsoft.Data.Sqlite`) |
| [`EricksonLopez.Inbox.EntityFrameworkCore`](https://www.nuget.org/packages/EricksonLopez.Inbox.EntityFrameworkCore) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Inbox.EntityFrameworkCore?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Inbox.EntityFrameworkCore) | Entity Framework Core two-phase consumer Inbox store (`DbContext` integration) |
| [`EricksonLopez.Outbox.Events`](https://www.nuget.org/packages/EricksonLopez.Outbox.Events) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Events?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Events) | Domain & integration events integration with `EricksonLopez.Events` (`OutboxEventPublisher`) |
| [`EricksonLopez.Outbox.EntityFrameworkCore`](https://www.nuget.org/packages/EricksonLopez.Outbox.EntityFrameworkCore) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.EntityFrameworkCore?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.EntityFrameworkCore) | Entity Framework Core `DbContext` integration and model builder extensions |
| [`EricksonLopez.Outbox.Storage.PostgreSql`](https://www.nuget.org/packages/EricksonLopez.Outbox.Storage.PostgreSql) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Storage.PostgreSql?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Storage.PostgreSql) | PostgreSQL native storage provider (`Npgsql` with `FOR UPDATE SKIP LOCKED` & `UNNEST`) |
| [`EricksonLopez.Outbox.Storage.SqlServer`](https://www.nuget.org/packages/EricksonLopez.Outbox.Storage.SqlServer) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Storage.SqlServer?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Storage.SqlServer) | SQL Server native storage provider (`Microsoft.Data.SqlClient` with `READPAST`) |
| [`EricksonLopez.Outbox.Storage.MySql`](https://www.nuget.org/packages/EricksonLopez.Outbox.Storage.MySql) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Storage.MySql?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Storage.MySql) | MySQL native storage provider (`MySqlConnector` with `SKIP LOCKED`) |
| [`EricksonLopez.Outbox.Storage.MariaDb`](https://www.nuget.org/packages/EricksonLopez.Outbox.Storage.MariaDb) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Storage.MariaDb?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Storage.MariaDb) | MariaDB native storage provider (`MySqlConnector`) |
| [`EricksonLopez.Outbox.Storage.Oracle`](https://www.nuget.org/packages/EricksonLopez.Outbox.Storage.Oracle) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Storage.Oracle?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Storage.Oracle) | Oracle Database native storage provider (`Oracle.ManagedDataAccess.Core`) |
| [`EricksonLopez.Outbox.Storage.Sqlite`](https://www.nuget.org/packages/EricksonLopez.Outbox.Storage.Sqlite) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Storage.Sqlite?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Storage.Sqlite) | SQLite embedded storage provider (`Microsoft.Data.Sqlite`) |
| [`EricksonLopez.Outbox.Storage.MongoDb`](https://www.nuget.org/packages/EricksonLopez.Outbox.Storage.MongoDb) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Storage.MongoDb?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Storage.MongoDb) | MongoDB transactional document storage (`MongoDB.Driver` with `IClientSessionHandle`) |
| [`EricksonLopez.Outbox.Brokers.RabbitMQ`](https://www.nuget.org/packages/EricksonLopez.Outbox.Brokers.RabbitMQ) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Brokers.RabbitMQ?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Brokers.RabbitMQ) | RabbitMQ physical broker publisher (`RabbitMQ.Client` 7.x) |
| [`EricksonLopez.Outbox.Brokers.Kafka`](https://www.nuget.org/packages/EricksonLopez.Outbox.Brokers.Kafka) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Brokers.Kafka?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Brokers.Kafka) | Apache Kafka physical broker publisher (`Confluent.Kafka` 2.x) |
| [`EricksonLopez.Outbox.Brokers.AzureServiceBus`](https://www.nuget.org/packages/EricksonLopez.Outbox.Brokers.AzureServiceBus) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Brokers.AzureServiceBus?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Brokers.AzureServiceBus) | Azure Service Bus broker publisher (`Azure.Messaging.ServiceBus` 7.x) |
| [`EricksonLopez.Outbox.Brokers.AzureEventHubs`](https://www.nuget.org/packages/EricksonLopez.Outbox.Brokers.AzureEventHubs) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Brokers.AzureEventHubs?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Brokers.AzureEventHubs) | Azure Event Hubs streaming broker publisher (`Azure.Messaging.EventHubs` 5.x) |
| [`EricksonLopez.Outbox.Brokers.AwsSqs`](https://www.nuget.org/packages/EricksonLopez.Outbox.Brokers.AwsSqs) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Brokers.AwsSqs?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Brokers.AwsSqs) | AWS SQS physical broker publisher (`AWSSDK.SQS` 3.x) |
| [`EricksonLopez.Outbox.Brokers.GooglePubSub`](https://www.nuget.org/packages/EricksonLopez.Outbox.Brokers.GooglePubSub) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Brokers.GooglePubSub?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Brokers.GooglePubSub) | Google Cloud Pub/Sub broker publisher (`Google.Cloud.PubSub.V1` 3.x) |
| [`EricksonLopez.Outbox.Brokers.Nats`](https://www.nuget.org/packages/EricksonLopez.Outbox.Brokers.Nats) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Brokers.Nats?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Brokers.Nats) | NATS physical broker publisher (`NATS.Client.Core` 2.x) |
| [`EricksonLopez.Outbox.Brokers.RedisStreams`](https://www.nuget.org/packages/EricksonLopez.Outbox.Brokers.RedisStreams) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Brokers.RedisStreams?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Brokers.RedisStreams) | Redis Streams broker publisher (`StackExchange.Redis` 2.x) |
| [`EricksonLopez.Outbox.MassTransit`](https://www.nuget.org/packages/EricksonLopez.Outbox.MassTransit) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.MassTransit?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.MassTransit) | MassTransit `IBrokerPublisher` adapter and `InboxIdempotencyFilter` |
| [`EricksonLopez.Outbox.Mediator`](https://www.nuget.org/packages/EricksonLopez.Outbox.Mediator) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Mediator?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Mediator) | High-performance NativeAOT source-generated mediator adapter |
| [`EricksonLopez.Outbox.MediatR`](https://www.nuget.org/packages/EricksonLopez.Outbox.MediatR) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.MediatR?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.MediatR) | Legacy MediatR adapter (deprecated in favor of Mediator, see ADR-036) |
| [`EricksonLopez.Outbox.NServiceBus`](https://www.nuget.org/packages/EricksonLopez.Outbox.NServiceBus) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.NServiceBus?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.NServiceBus) | NServiceBus outgoing pipeline behavior and feature integration |
| [`EricksonLopez.Outbox.Rebus`](https://www.nuget.org/packages/EricksonLopez.Outbox.Rebus) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Rebus?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Rebus) | Rebus outgoing pipeline step and decorator integration |
| [`EricksonLopez.Outbox.Brighter`](https://www.nuget.org/packages/EricksonLopez.Outbox.Brighter) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Brighter?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Brighter) | Paramore.Brighter command processor producer adapter |
| [`EricksonLopez.Outbox.Dapr`](https://www.nuget.org/packages/EricksonLopez.Outbox.Dapr) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Dapr?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Dapr) | Dapr Pub/Sub cloud-native broker adapter |
| [`EricksonLopez.Outbox.Aspire`](https://www.nuget.org/packages/EricksonLopez.Outbox.Aspire) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Aspire?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Aspire) | .NET Aspire cloud-native component for metrics, tracing, and health checks |
| [`EricksonLopez.Outbox.OpenTelemetry`](https://www.nuget.org/packages/EricksonLopez.Outbox.OpenTelemetry) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.OpenTelemetry?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.OpenTelemetry) | W3C `traceparent` / `tracestate` distributed trace propagator (`OutboxW3CTracePropagator`) |
| [`EricksonLopez.Outbox.Serialization.Protobuf`](https://www.nuget.org/packages/EricksonLopez.Outbox.Serialization.Protobuf) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Serialization.Protobuf?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Serialization.Protobuf) | Binary serializer using Protocol Buffers (`protobuf-net`) |
| [`EricksonLopez.Outbox.Serialization.MessagePack`](https://www.nuget.org/packages/EricksonLopez.Outbox.Serialization.MessagePack) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Serialization.MessagePack?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Serialization.MessagePack) | Binary serializer using MessagePack (`MessagePack-CSharp`) |
| [`EricksonLopez.Outbox.SourceGenerators`](https://www.nuget.org/packages/EricksonLopez.Outbox.SourceGenerators) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.SourceGenerators?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.SourceGenerators) | Incremental Roslyn source generator for compile-time type mapping |
| [`EricksonLopez.Outbox.Analyzers`](https://www.nuget.org/packages/EricksonLopez.Outbox.Analyzers) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Outbox.Analyzers?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Outbox.Analyzers) | Roslyn analyzers and automated CodeFix providers (`OUTBOX001`–`OUTBOX013`) |

---

## 📚 Documentation

> 🌐 **Official Portal & Documentation Hubs:** [EricksonLopez.Outbox Library Landing](https://ericksonlopez.dev/libraries/outbox/) · [Conceptual Docs](https://ericksonlopez.dev/docs/outbox/) · [API Reference](https://ericksonlopez.dev/api-reference/outbox/) · [GitHub Docs](https://github.com/ericksonlopezf/dotnet-outbox/tree/main/docs)

### 🎓 Step-by-Step Interactive Showcase (Levels 00 to 13)

| Level | Topic | Description |
|---|---|---|
| [**Level 00**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/showcase/level-00-introduction.md) | **Architecture & Philosophy** | Core architectural foundations, Dual-Write problem, and zero-allocation guarantees |
| [**Level 01**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/showcase/level-01-getting-started.md) | **Getting Started & Primitives** | Fundamental usage, message decoration, and primary `IOutbox` store APIs |
| [**Level 02**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/showcase/level-02-configuration.md) | **Configuration & Registration** | Complete DI setup, storage providers, serializers, and dispatcher tuning |
| [**Level 03**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/showcase/level-03-real-use-cases.md) | **Real-World Use Cases** | Clean Architecture handlers, multi-step workflows, and idempotent consumers |
| [**Level 04**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/showcase/level-04-domain-events.md) | **Domain Events Integration** | EF Core entity change tracking interceptor and `EricksonLopez.Events` bridge |
| [**Level 05**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/showcase/level-05-processing.md) | **Processing & Dispatcher Engine** | Adaptive Poller mechanics, bounded channels, and worker thread lifecycle |
| [**Level 06**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/showcase/level-06-error-handling.md) | **Error Handling & Dead Letters** | Retry policies, exponential backoff, circuit breaking, and DLQ management |
| [**Level 07**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/showcase/level-07-scalability.md) | **Scalability & Partitioning** | Multi-instance Kubernetes concurrency, row-level locks, and multi-tenancy |
| [**Level 08**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/showcase/level-08-customization.md) | **Customization & Middlewares** | Building custom `IOutboxMiddleware` pipelines, header enrichment, and filters |
| [**Level 09**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/showcase/level-09-extensions.md) | **Framework Extensions** | MassTransit, Mediator, NServiceBus, Rebus, Brighter, and Dapr integrations |
| [**Level 10**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/showcase/level-10-enterprise-architecture.md) | **Enterprise Architecture & Aspire** | Cloud-native .NET Aspire deployment, service defaults, and distributed tracing |
| [**Level 11**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/showcase/level-11-administration.md) | **Administration & Maintenance** | Table cleanup background services, index tuning, and database retention |
| [**Level 12**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/showcase/level-12-testing.md) | **Testing & Verification** | Unit testing with `InMemoryOutboxStore`, fake brokers, and Testcontainers |
| [**Level 13**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/showcase/level-13-diagnostics.md) | **Diagnostics & Observability** | OpenTelemetry meters, counters, histograms, activity sources, and Grafana |

### 📖 Technical Reference & Architecture Guides

- [**Architecture & Invariants**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/architecture.md) — Complete architectural blueprint, system layers, and concurrency models.
- [**Architectural Decision Records (ADRs)**](https://github.com/ericksonlopezf/dotnet-outbox/tree/main/docs/adr) — Authoritative index of ADRs (`ADR-001` through `ADR-039`, plus `REJECT-005`) and design rationale.
- [**Public API Reference Guide**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/api-reference.md) — Exhaustive Microsoft Learn-style API documentation.
- [**Cookbook & Recipes**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/cookbook.md) — Ready-to-use production recipes for ADO.NET, EF Core, batching, and inbox filters.
- [**Comparative Analysis**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/comparative-analysis.md) — Objective evaluation across 19 technical axes vs MassTransit, Wolverine, CAP, and NServiceBus.
- [**Performance & Benchmarks**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/benchmark-results.md) — Reproducible BenchmarkDotNet results, competitor timings, and allocation matrices.
- [**Performance Overview**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/performance.md) — Core performance architecture, database tuning, and zero-allocation serialization overview.
- [**Performance Tuning Guide**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/performance-guide.md) — Practical guide to zero-allocation pipelines, index optimization, and buffer tuning.
- [**Quality Gates & Code Analysis**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/quality-gates.md) — Stryker mutation testing thresholds, SonarCloud analysis, and NativeAOT compiler gates.
- [**Compatibility Matrix**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/compatibility-matrix.md) — .NET TFM support policies, storage engine matrices, and broker compatibility.
- [**Multi-Tenancy Guide**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/multi-tenancy.md) — Tenant-partitioned outboxes, schema isolation, and tenant context propagation.
- [**Rate Limiting & Throughput**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/rate-limiting.md) — Backlog-aware rate limiters and leaky-bucket broker protection.
- [**Error Sanitization & Security**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/error-sanitization.md) — Safe error persistence, PII redacting, and security compliance.
- [**CI/CD Pipeline Guide**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/ci-cd.md) — GitHub Actions workflow specifications, NativeAOT smoke tests, and OIDC publishing.
- [**Migration Guide**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/migration-guide.md) — Step-by-step migration from MassTransit Outbox, CAP, or legacy MediatR.
- [**Troubleshooting & FAQ**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/troubleshooting.md) — In-depth diagnostic solutions for common production pitfalls.
- [**Repository Inventory**](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/repository-inventory.md) — Exhaustive listing of all 44 packages, test suites, and third-party dependencies.

---

## 📥 Installation

Install the core packages, storage providers, broker publishers, and tooling via the .NET CLI:

### 1. Core Package (Required)

```bash
# Core Outbox engine & abstractions
dotnet add package EricksonLopez.Outbox
dotnet add package EricksonLopez.Outbox.Abstractions

# Standalone Consumer Idempotency & Inbox contracts
dotnet add package EricksonLopez.Inbox
dotnet add package EricksonLopez.Inbox.Abstractions
```

### 2. Optional Framework, Storage & Integration Packages

```bash
# Storage Providers (select your persistence engine)
dotnet add package EricksonLopez.Outbox.Storage.PostgreSql
dotnet add package EricksonLopez.Outbox.Storage.SqlServer
dotnet add package EricksonLopez.Outbox.EntityFrameworkCore
dotnet add package EricksonLopez.Outbox.Storage.MySql
dotnet add package EricksonLopez.Outbox.Storage.MariaDb
dotnet add package EricksonLopez.Outbox.Storage.Oracle
dotnet add package EricksonLopez.Outbox.Storage.Sqlite
dotnet add package EricksonLopez.Outbox.Storage.MongoDb

# Message Broker Publishers (select 1 or more)
dotnet add package EricksonLopez.Outbox.Brokers.RabbitMQ
dotnet add package EricksonLopez.Outbox.Brokers.Kafka
dotnet add package EricksonLopez.Outbox.Brokers.AzureServiceBus
dotnet add package EricksonLopez.Outbox.Brokers.AzureEventHubs
dotnet add package EricksonLopez.Outbox.Brokers.AwsSqs
dotnet add package EricksonLopez.Outbox.Brokers.GooglePubSub
dotnet add package EricksonLopez.Outbox.Brokers.Nats
dotnet add package EricksonLopez.Outbox.Brokers.RedisStreams

# Enterprise Framework Adapters, Events & Binary Serialization
dotnet add package EricksonLopez.Outbox.Events
dotnet add package EricksonLopez.Outbox.Mediator
dotnet add package EricksonLopez.Outbox.MassTransit
dotnet add package EricksonLopez.Outbox.NServiceBus
dotnet add package EricksonLopez.Outbox.Rebus
dotnet add package EricksonLopez.Outbox.Brighter
dotnet add package EricksonLopez.Outbox.Dapr
dotnet add package EricksonLopez.Outbox.Aspire
dotnet add package EricksonLopez.Outbox.OpenTelemetry
dotnet add package EricksonLopez.Outbox.Serialization.Protobuf
dotnet add package EricksonLopez.Outbox.Serialization.MessagePack
# Legacy transitional bridge (non-AOT; prefer EricksonLopez.Outbox.Mediator):
# dotnet add package EricksonLopez.Outbox.MediatR

# Two-Phase Consumer Inbox Storage & Integration Adapters
dotnet add package EricksonLopez.Inbox.PostgreSql
dotnet add package EricksonLopez.Inbox.SqlServer
dotnet add package EricksonLopez.Inbox.EntityFrameworkCore
dotnet add package EricksonLopez.Inbox.MySql
dotnet add package EricksonLopez.Inbox.MariaDb
dotnet add package EricksonLopez.Inbox.Oracle
dotnet add package EricksonLopez.Inbox.Sqlite
dotnet add package EricksonLopez.Inbox.AspNetCore
dotnet add package EricksonLopez.Inbox.Events
```

### 3. Analyzers, Source Generators & Testing Packages

```bash
# Compile-time Roslyn Source Generators & Diagnostic Analyzers (OUTBOX001-OUTBOX013)
dotnet add package EricksonLopez.Outbox.SourceGenerators
dotnet add package EricksonLopez.Outbox.Analyzers

# In-memory fenced outbox store, fake brokers, and fluent test assertions
dotnet add package EricksonLopez.Outbox.Testing
```

---

## 🚀 Quick Start

### 1. Define Message Contracts with Source Generation

Decorate message records with `[OutboxMessage]` to assign stable, versioned type aliases:

```csharp
using System;
using System.Text.Json.Serialization;
using EricksonLopez.Outbox.Contracts; // Required for [OutboxMessage] attribute

namespace MyApp.Contracts;

[OutboxMessage("order.created.v1")]
public sealed record OrderCreatedEvent(
    Guid Id,
    Guid OrderId,
    string CustomerId,
    decimal TotalAmount,
    DateTimeOffset CreatedAt);

// NativeAOT JSON context for zero-reflection serialization
[JsonSerializable(typeof(OrderCreatedEvent))]
public partial class AppJsonSerializerContext : JsonSerializerContext;
```

### 2. Configure Services in `Program.cs`

```csharp
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.Serialization;
using EricksonLopez.Outbox.Storage.PostgreSql;
using EricksonLopez.Outbox.RabbitMQ;
using MyApp.Contracts;

var builder = WebApplication.CreateBuilder(args);

// 1. Register Core Outbox & NativeAOT Serializer
builder.Services.AddOutbox(options =>
{
    options.UseSerializer(new NativeAotJsonSerializer(AppJsonSerializerContext.Default));
    options.ConfigureRuntimeOptions(ro =>
    {
        ro.ThrowOnUnregisteredType = true;
        ro.DeleteOnDispatch = true; // Auto-purge dispatched messages to prevent table bloat
    });
});

// 2. Register Storage Provider (PostgreSQL Raw ADO.NET)
builder.Services.AddSingleton<IOutboxRepository, PostgreSqlOutboxRepository>();

// 3. Register Broker Publisher (RabbitMQ)
builder.Services.AddSingleton<IBrokerPublisher, RabbitMQBrokerPublisher>();

// 4. Register Background Dispatcher Daemon with Adaptive Polling
builder.Services.AddOutboxDispatcher(options =>
{
    options.BatchSize = 100;
    options.UseAdaptivePolling = true;
    options.MaxDegreeOfParallelism = Environment.ProcessorCount;
});

var app = builder.Build();
```

### 3. Store Messages Atomically in Database Transactions

```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Persistence;
using MyApp.Contracts;
using Npgsql;

public sealed class OrderService
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly IOutbox _outbox;

    public OrderService(NpgsqlDataSource dataSource, IOutbox outbox)
    {
        _dataSource = dataSource;
        _outbox = outbox;
    }

    public async Task PlaceOrderAsync(Guid orderId, string customerId, decimal total, CancellationToken ct)
    {
        await using var conn = await _dataSource.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        // 1. Mutate domain state in PostgreSQL
        await using var cmd = new NpgsqlCommand(
            "INSERT INTO orders (id, customer_id, total, status) VALUES (@id, @cid, @tot, 'Created')",
            conn, tx);
        cmd.Parameters.AddWithValue("id", orderId);
        cmd.Parameters.AddWithValue("cid", customerId);
        cmd.Parameters.AddWithValue("tot", total);
        await cmd.ExecuteNonQueryAsync(ct);

        // 2. Store outbox message in the exact same transaction context
        var @event = new OrderCreatedEvent(Guid.NewGuid(), orderId, customerId, total, DateTimeOffset.UtcNow);
        await _outbox.StoreAsync(@event, tx.ToOutboxContext(), ct);

        // 3. Commit atomically — both writes succeed or both rollback
        await tx.CommitAsync(ct);
    }
}
```

### 4. Fluent Message Construction with Metadata & Scheduling

```csharp
// Fluent publishing with Correlation ID, custom headers, and scheduled delivery
await _outbox.Publish(@event)
    .WithTransaction(tx.ToOutboxContext())         // Bind the ambient transaction
    .WithCorrelationId(Guid.NewGuid().ToString("N"))
    .WithCausationId("cmd-checkout-9812")
    .WithHeader("tenant-id", "tenant-eu-01")
    .WithDelay(TimeSpan.FromMinutes(5))           // Delayed dispatch
    .StoreAsync(ct);
```

### 5. Deduplicate Consumer Execution with the Two-Phase Idempotent Inbox

```csharp
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox;
using EricksonLopez.Inbox.Persistence;
using MyApp.Contracts;

[InboxConsumer("order.created.v1")]
public sealed class OrderCreatedConsumer
{
    private readonly IIdempotencyChecker _idempotencyChecker;

    public OrderCreatedConsumer(IIdempotencyChecker idempotencyChecker)
    {
        _idempotencyChecker = idempotencyChecker;
    }

    public async Task HandleAsync(
        OrderCreatedEvent message,
        string messageId,
        IInboxTransactionContext transaction,
        CancellationToken ct)
    {
        // Atomically claims lease (InProgress), executes handler once, and marks Completed
        await _idempotencyChecker.ExecuteIdempotentlyAsync(
            messageId: messageId,
            consumerName: "order-billing-service",
            handler: token => new ValueTask(ProcessBillingAsync(message, token)),
            transaction: transaction,
            cancellationToken: ct);
    }

    private static Task ProcessBillingAsync(OrderCreatedEvent message, CancellationToken ct) => Task.CompletedTask;
}
```

---

## 💡 Core Use Cases

### Use Case 1: Clean Architecture CQRS Command Handler with ADO.NET

```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Persistence;
using Npgsql;

public sealed record CreateProductCommand(Guid ProductId, string Sku, decimal Price);
public sealed record ProductCreatedEvent(Guid Id, Guid ProductId, string Sku, decimal Price);

public sealed class CreateProductCommandHandler
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly IOutbox _outbox;

    public CreateProductCommandHandler(NpgsqlDataSource dataSource, IOutbox outbox)
    {
        _dataSource = dataSource;
        _outbox = outbox;
    }

    public async Task HandleAsync(CreateProductCommand command, CancellationToken ct)
    {
        await using var conn = await _dataSource.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        await using var cmd = new NpgsqlCommand(
            "INSERT INTO products (id, sku, price) VALUES (@id, @sku, @price)", conn, tx);
        cmd.Parameters.AddWithValue("id", command.ProductId);
        cmd.Parameters.AddWithValue("sku", command.Sku);
        cmd.Parameters.AddWithValue("price", command.Price);
        await cmd.ExecuteNonQueryAsync(ct);

        await _outbox.StoreAsync(
            new ProductCreatedEvent(Guid.NewGuid(), command.ProductId, command.Sku, command.Price),
            tx.ToOutboxContext(),
            ct);

        await tx.CommitAsync(ct);
    }
}
```

### Use Case 2: Entity Framework Core Aggregate Persistence

```csharp
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;

public sealed class OrderAppService
{
    private readonly AppDbContext _dbContext;
    private readonly IOutbox _outbox;

    public OrderAppService(AppDbContext dbContext, IOutbox outbox)
    {
        _dbContext = dbContext;
        _outbox = outbox;
    }

    public async Task ConfirmOrderAsync(Order order, CancellationToken ct)
    {
        await using var tx = await _dbContext.Database.BeginTransactionAsync(ct);

        // 1. Mutate domain entity
        order.Status = OrderStatus.Confirmed;

        // 2. Enqueue outbox message in the exact same transaction context
        var @event = new OrderConfirmedEvent(order.Id, order.Total);
        await _outbox.StoreAsync(@event, tx.GetDbTransaction().ToOutboxContext(), ct);

        // 3. Persist entity changes and outbox records atomically
        await _dbContext.SaveChangesAsync(ct);
        await tx.CommitAsync(ct);
    }
}
```

### Use Case 3: High-Throughput Zero-Allocation Batch Publishing

```csharp
using System;
using System.Buffers;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Persistence;

public sealed class TelemetryBatchService
{
    private readonly IOutbox _outbox;

    public TelemetryBatchService(IOutbox outbox) => _outbox = outbox;

    public async ValueTask PublishBatchAsync(
        ReadOnlyMemory<DeviceTelemetryEvent> telemetrySlice,
        IOutboxTransactionContext txContext,
        CancellationToken ct)
    {
        // Inserts contiguous memory slice via pooled ArrayPool<OutboxMessage> and single SQL UNNEST batch
        await _outbox.StoreAsync(telemetrySlice, txContext, ct);
    }
}
```

### Use Case 4: Scheduled & Delayed Delivery

```csharp
// Option A — Relative delay via WithDelay(TimeSpan)
var reminderEvent = new PaymentReminderEvent(invoice.Id, invoice.DueDate);

await _outbox.Publish(reminderEvent)
    .WithTransaction(tx.ToOutboxContext())    // Bind the ambient transaction
    .WithCorrelationId(invoice.Id.ToString())
    .WithDelay(TimeSpan.FromHours(24))        // deliver_at = UtcNow + 24h
    .StoreAsync(ct);

// Option B — Absolute timestamp via WithDeliverAt(DateTimeOffset)
// Prefer this when you need to align delivery to a business calendar date.
var followUpAt = invoice.DueDate.AddDays(3);

await _outbox.Publish(reminderEvent)
    .WithTransaction(tx.ToOutboxContext())
    .WithCorrelationId(invoice.Id.ToString())
    .WithDeliverAt(followUpAt)               // deliver_at = explicit absolute timestamp
    .StoreAsync(ct);
```

> [!NOTE]
> Both `WithDelay` and `WithDeliverAt` set the `deliver_at` column. The dispatcher skips messages where `deliver_at > NOW()`. This is a **visibility timeout**, not a scheduler — see [ADR-025](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/adr/025-no-scheduler.md).

### Use Case 5: ASP.NET Core HTTP `Idempotency-Key` Endpoint Filter

```csharp
using EricksonLopez.Inbox;
using EricksonLopez.Inbox.AspNetCore;
using EricksonLopez.Inbox.PostgreSql;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;

var builder = WebApplication.CreateBuilder(args);

// Register two-phase Inbox store and core idempotency services
builder.Services.AddInbox();
builder.Services.AddPostgreSqlInbox();

var app = builder.Build();

app.MapPost("/api/checkout", async (CheckoutRequest request) =>
{
    return Results.Ok(new { status = "Payment Processed" });
})
.RequireIdempotency("Idempotency-Key"); // Automatically intercepts and deduplicates HTTP requests
```

### Use Case 6: MassTransit / Mediator Pipeline Consumer Deduplication

```csharp
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox;
using MassTransit;

public sealed class ProcessPaymentConsumer : IConsumer<ProcessPaymentCommand>
{
    private readonly IInboxConsumerFilter _inboxFilter;

    public ProcessPaymentConsumer(IInboxConsumerFilter inboxFilter) => _inboxFilter = inboxFilter;

    public async Task Consume(ConsumeContext<ProcessPaymentCommand> context)
    {
        // Atomically claims lease, executes handler once, and marks Completed (or throws InboxMessageInProgressException)
        await _inboxFilter.ExecuteIdempotentlyAsync(
            messageId: context.MessageId.ToString()!,
            consumerName: nameof(ProcessPaymentConsumer),
            handler: async ct =>
            {
                await ProcessPaymentAsync(context.Message, ct);
            },
            cancellationToken: context.CancellationToken);
    }

    private static Task ProcessPaymentAsync(ProcessPaymentCommand command, CancellationToken ct) => Task.CompletedTask;
}
```

---

## 🔌 Configuration & Integrations

### ASP.NET Core & Minimal APIs

```csharp
builder.Services.AddOutbox(options =>
{
    // Runtime behavior options are configured via ConfigureRuntimeOptions:
    options.ConfigureRuntimeOptions(ro =>
    {
        ro.MaxPayloadSizeInBytes = 2 * 1024 * 1024; // 2 MB guard
        ro.MaxHeaderSizeInBytes = 64 * 1024;        // 64 KB guard
        ro.ThrowOnUnregisteredType = true;          // Fail-fast type safety
        ro.DeleteOnDispatch = true;                 // Prevents table bloat
    });
});

builder.Services.AddOutboxDispatcher(options =>
{
    options.BatchSize = 250;
    options.PollingInterval = TimeSpan.FromMilliseconds(500);
    options.UseAdaptivePolling = true;
    options.MaxDegreeOfParallelism = Environment.ProcessorCount;
    options.ChannelCapacity = 2000;
    options.MaxRetryCount = 5;
});

builder.Services.AddHealthChecks()
    .AddCheck<OutboxHealthCheck>("outbox_storage");
```

#### `OutboxRuntimeOptions` — Complete Property Reference

These properties are configured inside `options.ConfigureRuntimeOptions(ro => { ... })`:

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `SchemaName` | `string` | `"outbox"` | Database schema where outbox tables reside. |
| `TableName` | `string` | `"messages"` | Base name of the outbox messages table. |
| `MaxPayloadSizeInBytes` | `int` | `1,048,576` (1 MB) | Max serialized payload size. Throws `OutboxPayloadTooLargeException` if exceeded. |
| `MaxHeaderSizeInBytes` | `int` | `65,536` (64 KB) | Max serialized headers size. Throws `OutboxHeadersTooLargeException` if exceeded. |
| `ThrowOnUnregisteredType` | `bool` | `true` | Throws `OutboxTypeNotRegisteredException` if an unregistered type alias is encountered. |
| `DeleteOnDispatch` | `bool` | `true` | Physically deletes dispatched messages. Set to `false` for soft-delete audit trails (use `PurgeDispatchedMessagesAsync` for cleanup). |
| `MaxMessageAge` | `TimeSpan` | `30 days` | Maximum age before a message is eligible for cleanup or archival. |
| `MaxBackoffSeconds` | `int` | `3600` | Maximum exponential backoff delay (seconds) for failed messages awaiting retry. |
| `MaxStoreRatePerSecond` | `int` | `0` (unlimited) | Max messages stored per second via `IOutbox.StoreAsync`. Set to a positive value to rate-limit producers. `0` = no limit. |
| `LargeTableThreshold` | `int` | `50,000` | Row count above which exact `COUNT(*)` is bypassed in favor of catalog estimates (PostgreSQL). |
| `ReclaimBatchLimit` | `int` | `1000` | Max stale `InFlight` messages reclaimed per reclaim cycle. |
| `IncludeMessageTypeTag` | `bool` | `true` | Includes `messaging.message.type` dimension tag on OpenTelemetry metrics instruments. Disable for high-cardinality scenarios. |

### OpenTelemetry & Diagnostics

`EricksonLopez.Outbox` exports native OpenTelemetry telemetry, publishing native BCL `System.Diagnostics.Metrics` and `ActivitySource` traces:

```csharp
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;

builder.Services.AddOpenTelemetry()
    .WithTracing(tracing =>
    {
        tracing.AddSource("EricksonLopez.Outbox");
        tracing.AddOtlpExporter();
    })
    .WithMetrics(metrics =>
    {
        metrics.AddMeter("EricksonLopez.Outbox");
        metrics.AddOtlpExporter();
    });
```

### .NET Aspire Cloud-Native Component

```csharp
// Integrates telemetry, health checks, and options configuration automatically
builder.AddOutbox("outboxDb");
```

### NativeAOT JSON Serialization Context

To ensure 100% NativeAOT compatibility without reflection, declare your message contracts inside a `JsonSerializerContext`:

```csharp
using System.Text.Json.Serialization;
using MyApp.Contracts;

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    GenerationMode = JsonSourceGenerationMode.Default)]
[JsonSerializable(typeof(OrderCreatedEvent))]
[JsonSerializable(typeof(OrderConfirmedEvent))]
[JsonSerializable(typeof(ProductCreatedEvent))]
public partial class AppOutboxJsonContext : JsonSerializerContext;
```

### Roslyn Diagnostic Analyzers

The `EricksonLopez.Outbox.Analyzers` package enforces compile-time architectural integrity directly in your IDE:

| Diagnostic ID | Severity | Category | Description | CodeFix |
|---|:---:|---|---|:---:|
| `OUTBOX001` | **Error** | Design | Outbox message type is missing a public `Guid Id` property | ✅ Yes |
| `OUTBOX002` | **Error** | Usage | Type stored via Outbox is missing `[OutboxMessage("alias")]` attribute | ✅ Yes |
| `OUTBOX003` | **Warning** | Reliability | Consumer message handler is not decorated with `[InboxConsumer]` / `[IdempotentConsumer]` | ✅ Yes |
| `OUTBOX004` | **Warning** | Configuration | Potentially infinite or invalid retry policy (`MaxAttempts <= 0` or `> 100`) | ✅ Yes |
| `OUTBOX005` | **Error** | Configuration | `AddOutbox(...)` invoked without configuring a `JsonSerializerContext` or serializer | ✅ Yes |
| `OUTBOX006` | **Warning** | Usage | `IIntegrationEvent` implementer missing `[OutboxMessage("alias")]` attribute | ✅ Yes |
| `OUTBOX007` | **Warning** | Reliability | `StoreAsync` / `EnqueueAsync` called with a `null` or `default` transaction context | ✅ Yes |
| `OUTBOX008` | **Error** | Usage | `OutboxMessageBuilder<T>` returned by `Publish(...)` abandoned without calling `StoreAsync` | ❌ No |
| `OUTBOX009` | **Warning** | Configuration | `MaxRetryCount` configured to `0` (disables transient fault tolerance) | ❌ No |
| `OUTBOX010` | **Error** | Usage | Fluent builder `.StoreAsync()` called without prior `.WithTransaction(...)` | ❌ No |
| `OUTBOX011` | **Warning** | Reliability | `ReclaimTimeout` configured below 30 seconds (risk of premature lease stealing) | ❌ No |
| `OUTBOX012` | **Error** | Reliability | `IBrokerPublisher.PublishRawAsync` returns `default(DispatchResult)` or `new DispatchResult()` | ❌ No |
| `OUTBOX013` | **Error** | Configuration | `[OutboxMessage]` type missing `[JsonSerializable(typeof(T))]` in `JsonSerializerContext` | ❌ No |

---

## 🧪 Testing & Quality

`EricksonLopez.Outbox` is engineered under the highest standards of automated quality assurance.

### In-Memory Verification Harness

Test command handlers and business services without spinning up real database containers:

```csharp
using System;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Testing;
using Xunit;

public sealed class OrderServiceTests
{
    [Fact]
    public async Task PlaceOrder_StoresMessageInOutbox_WithFluentAssertions()
    {
        // Arrange: In-memory store completely isolates tests from physical databases
        var store = new InMemoryOutboxStore();
        var fakeTx = new OutboxTransactionContext(new object(), new object());
        var service = new OrderService(store);
        var orderId = Guid.NewGuid();

        // Act
        await service.CreateOrderAsync(orderId, "cust-1", 100m, fakeTx);

        // Assert: Fluent assertions API provided by EricksonLopez.Outbox.Testing
        store.ShouldHavePublishedOnce<OrderCreatedEvent>(e => e.OrderId == orderId && e.CustomerId == "cust-1");
        store.ShouldNotHavePublished<OrderCancelledEvent>();
    }
}
```

### Mutation Testing & Quality Gates

Code coverage alone is insufficient for mission-critical transactional infrastructure. We enforce mutation testing via **Stryker.NET** across the entire solution:

- **Target Mutation Score**: **100%** mutant kill rate.
- **Enforced Build Break Threshold**: **≥95%** mutation score required in CI.
- **SonarCloud Quality Gate**: Zero bugs, zero vulnerabilities, Maintainability Rating A.
- **AOT Smoke Tests**: Every commit executes automated NativeAOT linux-x64 binary compilations with warnings treated as errors (`DOTNET_EnableAotCompilationWarningsAsErrors=true`).

---

## ⚡ Performance Benchmarks

> **Environment:** .NET 10.0.10 (10.0.1026.32716), X64 RyuJIT AVX-512F+CD+BW+DQ+VL+VBMI, BenchmarkDotNet v0.15.8, Windows 11.  
> Storage: `InMemoryOutboxStore` (isolates framework CPU/GC overhead from network I/O).

### Competitor Comparison — `StoreAsync` (Single Message)

| Method | Mean | Error | StdDev | Ratio | Allocated | Alloc Ratio |
|---|---:|---:|---:|---:|---:|---:|
| **EricksonLopez.Outbox** | **256.3 ns** | **±1.43 ns** | **±1.27 ns** | **1.00** | **448 B** | **1.00** |
| CAP `StoreAsync` | 855.7 ns | ±7.30 ns | ±6.47 ns | 3.34 | 1,664 B | 3.71 |
| NServiceBus `StoreAsync` | 25,423.8 ns | ±194.01 ns | ±181.48 ns | 99.19 | 5,457 B | 12.18 |

### Serialization — `IBufferWriter<byte>` vs Allocating Path

| Method | Payload | Mean | P50 | Ratio | Allocated | Alloc Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `Serialize_Allocating` (baseline) | 512 B | 89.43 ns | 88.97 ns | 1.00 | 592 B | 1.00 |
| **`Serialize_BufferWriter`** | 512 B | **65.84 ns** | **65.72 ns** | **0.74** | **32 B** | **0.05** |
| `Serialize_Allocating` (baseline) | 10 KB | 593.30 ns | 589.95 ns | 1.00 | 10,320 B | 1.00 |
| **`Serialize_BufferWriter`** | 10 KB | **336.76 ns** | **337.06 ns** | **0.57** | **32 B** | **0.003** |
| `Serialize_Allocating` (baseline) | 100 KB | 7,766.59 ns | 7,771.87 ns | 1.00 | 102,573 B | 1.000 |
| **`Serialize_BufferWriter`** | 100 KB | **3,379.60 ns** | **3,378.79 ns** | **0.44** | **32 B** | **~0** |

### Concurrency — Parallel `StoreAsync` Scaling

| Threads | Mean | StdDev | P50 | P95 | Ops/sec | Allocated |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 846.7 ns | ±10.68 ns | 844.8 ns | 864.4 ns | 1,181,111 | 728 B |
| 4 | 1,545.6 ns | ±20.46 ns | 1,539.0 ns | 1,579.6 ns | 646,999 | 2,600 B |
| 16 | 4,474.8 ns | ±509.67 ns | 4,316.9 ns | 5,529.0 ns | 223,472 | 9,800 B |
| 64 | 9,699.6 ns | ±131.66 ns | 9,702.9 ns | 9,879.6 ns | 103,097 | 38,601 B |

### Batch Store Performance

| Batch Size | Mean | P50 | P95 | Ops/sec | Allocated | ns/msg |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 248.6 ns | 248.2 ns | 250.6 ns | 4,022,794 | 344 B | **248.6 ns** |
| 100 | 17.75 μs | 17.75 μs | 17.86 μs | 56,330 | 34.64 KB | **177.5 ns** |
| 1,000 | 183.89 μs | 183.75 μs | 185.47 μs | 5,438 | 351.03 KB | **183.9 ns** |
| 10,000 | 1.87 ms | 1.87 ms | 1.89 ms | 535 | 3.52 MB | **186.9 ns** |

### Type Resolution via `FrozenDictionary`

| Method | Mean | Allocated |
|---|---:|---:|
| `GetAlias` (Type → string) | **1.369 ns** | **0 B** |
| `Resolve` (string → Type) | **2.594 ns** | **0 B** |

**Key Takeaways:**
- **3.3× faster** and **73% less memory** than CAP in store operations.
- **99× faster** and **92% less memory** than NServiceBus.
- `IBufferWriter<byte>` pool serialization allocates a constant **32 bytes** regardless of payload size (up to **99.97% allocation reduction** vs traditional `byte[]` arrays).
- Linear batching with constant per-message cost (**~177–249 ns/msg**) up to 10,000 messages.
- Scales linearly to **64 concurrent threads** with zero lock contention.

---

## 🌐 Compatibility & Technical Matrix

### .NET Support Policy

All runtime, storage, broker, bridge, and testing packages target pure **.NET 10 LTS** (`net10.0`), while Roslyn compiler tooling packages target `netstandard2.0`:

| Framework | Type | Microsoft Support End Date | Status |
|---|---|---|:---:|
| **.NET 10** (`net10.0`) | LTS | November 2028 | ✅ Supported |
| **.NET Standard 2.0** (`netstandard2.0`) | Roslyn Tooling (`Analyzers`, `SourceGenerators`) | Host IDE / SDK | ✅ Supported |

### Package Compatibility Matrix

All 44 packable `src/` packages with their exact `<PackageId>`, target framework, and Native AOT / trimming status:

| Package | Target Framework | NativeAOT Ready | Trimmable | Notes |
|---|:---:|:---:|:---:|---|
| `EricksonLopez.Outbox` | `net10.0` | ✅ | ✅ | Core outbox engine & dispatcher |
| `EricksonLopez.Outbox.Abstractions` | `net10.0` | ✅ | ✅ | Zero-dependency outbox contracts |
| `EricksonLopez.Outbox.Testing` | `net10.0` | ✅ | ✅ | In-memory fenced test harness |
| `EricksonLopez.Outbox.Events` | `net10.0` | ✅ | ✅ | `EricksonLopez.Events` integration |
| `EricksonLopez.Outbox.EntityFrameworkCore` | `net10.0` | ❌ | ❌ | EF Core reflection (`IsAotCompatible=false`) |
| `EricksonLopez.Outbox.Storage.PostgreSql` | `net10.0` | ✅ | ✅ | `Npgsql` (`SKIP LOCKED` + `UNNEST`) |
| `EricksonLopez.Outbox.Storage.SqlServer` | `net10.0` | ❌ | ❌ | `Microsoft.Data.SqlClient` (`IsAotCompatible=false`) |
| `EricksonLopez.Outbox.Storage.MySql` | `net10.0` | ✅ | ✅ | `MySqlConnector` (`SKIP LOCKED`) |
| `EricksonLopez.Outbox.Storage.MariaDb` | `net10.0` | ✅ | ✅ | `MySqlConnector` (`SKIP LOCKED`) |
| `EricksonLopez.Outbox.Storage.Oracle` | `net10.0` | ❌ | ❌ | `Oracle.ManagedDataAccess.Core` (`IsAotCompatible=false`) |
| `EricksonLopez.Outbox.Storage.Sqlite` | `net10.0` | ✅ | ✅ | `Microsoft.Data.Sqlite` |
| `EricksonLopez.Outbox.Storage.MongoDb` | `net10.0` | ❌ | ❌ | `MongoDB.Driver` (`IsAotCompatible=false`) |
| `EricksonLopez.Outbox.Brokers.RabbitMQ` | `net10.0` | ✅ | ✅ | `RabbitMQ.Client` 7.x |
| `EricksonLopez.Outbox.Brokers.Kafka` | `net10.0` | ✅ | ✅ | `Confluent.Kafka` 2.x |
| `EricksonLopez.Outbox.Brokers.AzureServiceBus` | `net10.0` | ✅ | ✅ | `Azure.Messaging.ServiceBus` 7.x |
| `EricksonLopez.Outbox.Brokers.AzureEventHubs` | `net10.0` | ✅ | ✅ | `Azure.Messaging.EventHubs` 5.x |
| `EricksonLopez.Outbox.Brokers.AwsSqs` | `net10.0` | ✅ | ✅ | `AWSSDK.SQS` `4.x` (`4.1.100.2`) |
| `EricksonLopez.Outbox.Brokers.GooglePubSub` | `net10.0` | ❌ | ❌ | `Google.Protobuf` (`IsAotCompatible=false`) |
| `EricksonLopez.Outbox.Brokers.Nats` | `net10.0` | ✅ | ✅ | `NATS.Client.Core` `3.x` (`3.4.1`) |
| `EricksonLopez.Outbox.Brokers.RedisStreams` | `net10.0` | ✅ | ✅ | `StackExchange.Redis` `3.x` (`3.3.1`) |
| `EricksonLopez.Outbox.MassTransit` | `net10.0` | ❌ | ❌ | Host dependent (`IsAotCompatible=false`) |
| `EricksonLopez.Outbox.Mediator` | `net10.0` | ✅ | ✅ | Source-generated `EricksonLopez.Mediator` adapter |
| `EricksonLopez.Outbox.MediatR` | `net10.0` | ❌ | ❌ | Legacy non-AOT adapter ([ADR-036](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/adr/036-legacy-mediatr-adapter-non-aot-deprecation.md)) |
| `EricksonLopez.Outbox.NServiceBus` | `net10.0` | ❌ | ❌ | Host dependent (`IsAotCompatible=false`) |
| `EricksonLopez.Outbox.Rebus` | `net10.0` | ❌ | ❌ | Host dependent (`IsAotCompatible=false`) |
| `EricksonLopez.Outbox.Brighter` | `net10.0` | ❌ | ❌ | Host dependent (`IsAotCompatible=false`) |
| `EricksonLopez.Outbox.Dapr` | `net10.0` | ❌ | ❌ | Host dependent (`IsAotCompatible=false`) |
| `EricksonLopez.Outbox.Aspire` | `net10.0` | ✅ | ✅ | .NET Aspire component |
| `EricksonLopez.Outbox.OpenTelemetry` | `net10.0` | ✅ | ✅ | W3C `traceparent` / `tracestate` propagator |
| `EricksonLopez.Outbox.Serialization.Protobuf` | `net10.0` | ❌ | ❌ | Dynamic emit/reflection (`IsAotCompatible=false`) |
| `EricksonLopez.Outbox.Serialization.MessagePack` | `net10.0` | ❌ | ❌ | Dynamic emit/reflection (`IsAotCompatible=false`) |
| `EricksonLopez.Outbox.SourceGenerators` | `netstandard2.0` | N/A | N/A | Compile-time Roslyn source generator |
| `EricksonLopez.Outbox.Analyzers` | `netstandard2.0` | N/A | N/A | Compile-time Roslyn analyzer (`OUTBOX001`–`OUTBOX013`) |
| `EricksonLopez.Inbox` | `net10.0` | ✅ | ✅ | Standalone two-phase Inbox engine |
| `EricksonLopez.Inbox.Abstractions` | `net10.0` | ✅ | ✅ | Two-phase lease-fenced Inbox contracts |
| `EricksonLopez.Inbox.AspNetCore` | `net10.0` | ✅ | ✅ | HTTP `Idempotency-Key` endpoint filter |
| `EricksonLopez.Inbox.Events` | `net10.0` | ✅ | ✅ | Idempotent event handler deduplication |
| `EricksonLopez.Inbox.PostgreSql` | `net10.0` | ✅ | ✅ | PostgreSQL RLS-aware two-phase Inbox store |
| `EricksonLopez.Inbox.SqlServer` | `net10.0` | ❌ | ❌ | SQL Server two-phase Inbox store (`IsAotCompatible=false`) |
| `EricksonLopez.Inbox.MySql` | `net10.0` | ✅ | ✅ | MySQL two-phase Inbox store |
| `EricksonLopez.Inbox.MariaDb` | `net10.0` | ✅ | ✅ | MariaDB two-phase Inbox store |
| `EricksonLopez.Inbox.Oracle` | `net10.0` | ❌ | ❌ | Oracle two-phase Inbox store (`IsAotCompatible=false`) |
| `EricksonLopez.Inbox.Sqlite` | `net10.0` | ✅ | ✅ | SQLite two-phase Inbox store |
| `EricksonLopez.Inbox.EntityFrameworkCore` | `net10.0` | ❌ | ❌ | EF Core two-phase Inbox store (`IsAotCompatible=false`) |

### Storage Providers Matrix

| Database Engine | Storage Package | Client Driver | Concurrency Strategy | Production Status |
|---|---|---|---|:---:|
| **PostgreSQL** | `Storage.PostgreSql` | `Npgsql` | `FOR UPDATE SKIP LOCKED` + `UNNEST` | ⭐ Reference Standard |
| **SQL Server** | `Storage.SqlServer` | `Microsoft.Data.SqlClient` | `WITH (UPDLOCK, READPAST, ROWLOCK)` | ✅ Enterprise Production |
| **MySQL** | `Storage.MySql` | `MySqlConnector` | `FOR UPDATE SKIP LOCKED` (MySQL 8.0+) | ✅ Recommended |
| **MariaDB** | `Storage.MariaDb` | `MySqlConnector` | `FOR UPDATE SKIP LOCKED` (MariaDB 10.6+) | ✅ Recommended |
| **Oracle** | `Storage.Oracle` | `Oracle.ManagedDataAccess.Core` | `FOR UPDATE SKIP LOCKED` (12c+) | ✅ Enterprise Production |
| **MongoDB** | `Storage.MongoDb` | `MongoDB.Driver` | Atomic `FindOneAndUpdate` + Sessions | ✅ Enterprise Production |
| **SQLite** | `Storage.Sqlite` | `Microsoft.Data.Sqlite` | WAL-Mode Table Locking | ⚠️ Dev / Embedded Only |

### Message Brokers Matrix

| Broker | Package | Underlying SDK | Delivery Semantics |
|---|---|---|---|
| **RabbitMQ** | `Brokers.RabbitMQ` | `RabbitMQ.Client` 7.x | At-Least-Once |
| **Apache Kafka** | `Brokers.Kafka` | `Confluent.Kafka` 2.x | At-Least-Once |
| **Azure Service Bus** | `Brokers.AzureServiceBus` | `Azure.Messaging.ServiceBus` 7.x | At-Least-Once |
| **Azure Event Hubs** | `Brokers.AzureEventHubs` | `Azure.Messaging.EventHubs` 5.x | At-Least-Once |
| **AWS SQS** | `Brokers.AwsSqs` | `AWSSDK.SQS` `4.x` (`4.1.100.2`) | At-Least-Once |
| **Google Pub/Sub** | `Brokers.GooglePubSub` | `Google.Cloud.PubSub.V1` `3.x` (`3.40.0`) | At-Least-Once |
| **NATS** | `Brokers.Nats` | `NATS.Client.Core` `3.x` (`3.4.1`) | At-Least-Once |
| **Redis Streams** | `Brokers.RedisStreams` | `StackExchange.Redis` `3.x` (`3.3.1`) | At-Least-Once |

---

> **Target Framework & Lifecycle Policy**: Pure `.NET 10` (`net10.0` Modern LTS) runtime floor with `26` of `42` runtime packages declaring `<IsAotCompatible>true</IsAotCompatible>` (plus `16` reflection/driver/ORM adapters explicitly marked `<IsAotCompatible>false</IsAotCompatible>`) — alongside `.NET Standard 2.0` (`netstandard2.0`) exclusively for Roslyn analyzers and incremental source generators.

## 🏛️ Architecture & Design Principles

### Distributed Systems Invariants & Guarantees

| Dimension | Transactional Outbox (`IOutbox`) | Two-Phase Idempotent Inbox (`IInboxStore`) |
|---|---|---|
| **(a) Preconditions** | Active uncommitted DB transaction (`IOutboxTransactionContext`), `[OutboxMessage]` alias registered, payload `<= MaxPayloadSizeInBytes`, headers `<= MaxHeaderSizeInBytes`. | Non-empty `messageId` and `consumerName`, valid active transaction context (for DB-atomic completion), positive `leaseDuration` / retention TTL. |
| **(b) Consistency Boundary** | **ACID atomic persistence** with domain state in the producer database; external broker dispatch is strictly **`at-least-once`** (physical network sends cannot share an ACID commit with the DB). | **Effectively-once** execution per `(messageId, consumerName)` inside the transactional Inbox store (`TryClaimAsync` → `CompleteAsync`) via atomic `INSERT ... ON CONFLICT` / unique constraints. |
| **(c) Failure Model** | Producer validation/size breaches throw guard or `Outbox*Exception` before commit; broker dispatch returns `DispatchResult` (`Ok`, `FailAndRetry` with backoff, or `FailFatal` sanitized to `IDeadLetterRepository`). | `InFlightConflict` fails fast or triggers `InboxMessageInProgressException` (`409 Conflict` in `Inbox.AspNetCore`) so brokers nack/retry; handler failures call `ReleaseAsync` so redelivery succeeds; poison messages escalate to `IInboxDeadLetterStore`. |
| **(d) Temporal & Lease Semantics** | `DeliverAt` is a visibility delay (`deliver_at > UtcNow`), not a cron scheduler (`ADR-025`); in-flight claims carry monotonic `FencingToken`, renewed via `RenewLeaseAsync`, and reclaimed after `ReclaimTimeout` (default `5m`). | `TryClaimAsync` issues a time-bounded lease (`leaseDuration`); stale `InProgress` claims past lease expiry can be safely reclaimed, while `InboxCleanupBackgroundService` purges expired `Completed` records after `RetentionPeriod`. |
| **(e) Safety vs. Liveness** | **Safety**: `SKIP LOCKED` / `READPAST` + monotonic `FencingToken` prevent concurrent workers from double-confirming stale claims. **Liveness**: `AdaptivePoller` + `IPollerWakeup` + bounded `OutboxChannel` backpressure sustain burst throughput without DB/memory exhaustion. | **Safety**: Unique key + lease ownership prevent concurrent duplicate side effects. **Liveness**: Bounded lease TTLs + `ReleaseAsync` on failure prevent crashed consumers from permanently wedging message keys. |

### System Architecture & Data Flow

```mermaid
flowchart TD
    subgraph ClientApp["Client Application Layer"]
        Service["Application Service / Command Handler"]
        Domain["Domain Entities and Aggregates"]
    end

    subgraph CoreAbstractions["Core Abstractions and Domain Contracts"]
        IOutbox["IOutbox / OutboxMessageBuilder"]
        IOutboxTx["IOutboxTransactionContext"]
        IOutboxSerializer["IOutboxSerializer"]
        Contracts["[OutboxMessage] / [InboxConsumer]"]
    end

    subgraph PersistenceLayer["Persistence and Storage Layer"]
        OutboxRepo["IOutboxRepository (SQL / NoSQL)"]
        DLQRepo["IDeadLetterRepository"]
        InboxStore["IInboxStore (Two-Phase Lease-Fenced)"]
        DB[("Target Database (PostgreSQL / SQL Server / etc.)")]
    end

    subgraph DispatcherLayer["Dispatcher and Processing Engine"]
        Poller["AdaptivePoller / BackgroundService"]
        Channel["Bounded Channel&lt;OutboxMessage&gt;"]
        Pipeline["OutboxPipeline (Middlewares)"]
    end

    subgraph TransportLayer["Transport and Broker Layer"]
        BrokerPub["IBrokerPublisher"]
        Retry["RetryPolicy / CircuitBreakerState"]
        Broker[("External Broker (RabbitMQ / Kafka / Azure SB)")]
    end

    subgraph ConsumerLayer["Consumer and Inbox Deduplication Layer"]
        InboxFilter["IInboxConsumerFilter / IdempotentEndpointFilter"]
        ConsumerHandler["Consumer Message Handler"]
    end

    Service -->|"1. StoreAsync()"| IOutbox
    Domain -.->|"Events"| Service
    IOutbox -->|"2. Serialize"| IOutboxSerializer
    IOutbox -->|"3. Insert in TX"| OutboxRepo
    OutboxRepo -->|"4. Atomic Write"| DB

    Poller -->|"5. FetchPendingAsync (SKIP LOCKED)"| OutboxRepo
    Poller -->|"6. Write to Channel"| Channel
    Channel -->|"7. Consume Parallel"| Pipeline
    Pipeline -->|"8. Publish via IBrokerPublisher"| BrokerPub
    BrokerPub -->|"9. Physical Network Publish"| Broker
    BrokerPub -->|"10. DispatchResult"| Pipeline
    Pipeline -->|"11a. Success: MarkAsDispatchedAsync"| OutboxRepo
    Pipeline -->|"11b. Fatal: MarkAsFailedAsync / DLQ"| DLQRepo

    Broker -->|"12. Deliver Message"| ConsumerHandler
    ConsumerHandler -->|"13. ExecuteIdempotentlyAsync"| InboxFilter
    InboxFilter -->|"14. TryClaimAsync / CompleteAsync"| InboxStore
```

### Message Lifecycle State Machine

```mermaid
stateDiagram-v2
    [*] --> Pending : "StoreAsync() in DB Transaction"
    Pending --> InFlight : "FetchPendingAsync (SKIP LOCKED)"
    InFlight --> Dispatched : "BrokerPublisher returns DispatchResult.Ok()"
    InFlight --> Failed : "Transient failure and retryCount under MaxRetryCount"
    Failed --> InFlight : "Re-fetched when deliver_at <= UtcNow"
    InFlight --> DeadLettered : "Fatal failure or retryCount reached MaxRetryCount"
    InFlight --> Pending : "Crash Recovery (ReclaimStaleMessagesAsync)"
    Dispatched --> [*] : "Purged by OutboxCleanupService (or DeleteOnDispatch)"
    DeadLettered --> [*] : "Manual inspection / Deleted via IDeadLetterRepository"
```

### Adaptive Poller & Bounded Channel Backpressure (`AdaptivePoller` & `OutboxChannel`)

`OutboxDispatcherBackgroundService` decouples database harvesting from network broker publishing through an in-memory bounded channel (`OutboxChannel`) and `AdaptivePoller`:
- **Zero-Idle-Latency Burst Draining**: When `FetchPendingAsync` returns a full batch (`Count == BatchSize`), `AdaptivePoller` immediately resets the polling delay to `0 ms` to drain backlogs at maximum throughput.
- **Exponential Idle Backoff**: When the outbox table is empty, `AdaptivePoller` backs off exponentially up to `PollingInterval` (or wakes immediately when signalled via `IPollerWakeup`), minimizing idle database queries.
- **Bounded Channel Backpressure**: `OutboxChannel` enforces a bounded capacity (`BoundedChannelFullMode.Wait`). If downstream broker publishing slows down, the channel applies natural backpressure to `AdaptivePoller`, preventing unbounded memory growth.

### Sequential Dispatch Pipeline

```mermaid
sequenceDiagram
    autonumber
    participant D as "OutboxDispatcher"
    participant R as "IOutboxRepository"
    participant P as "OutboxPipeline"
    participant M as "IOutboxMiddleware"
    participant B as "IBrokerPublisher"
    participant K as "Broker (RabbitMQ/Kafka)"
    participant DLQ as "IDeadLetterRepository"

    D->>R: "FetchPendingAsync(batchSize) [SKIP LOCKED]"
    R-->>D: "IReadOnlyList<OutboxMessage>"
    loop For each message in batch
        D->>P: "ExecuteAsync(message, metadata, ct)"
        P->>M: "InvokeAsync(message, metadata, next, ct)"
        M->>B: "PublishRawAsync(message, metadata, context)"
        B->>K: "Send Physical Packet"
        alt Physical Send Succeeded
            K-->>B: "ACK"
            B-->>M: "DispatchResult.Ok()"
            M-->>P: "DispatchResult.Ok()"
            P-->>D: "Success"
            D->>R: "MarkAsDispatchedAsync(messages)"
        else Transient Failure (Network/Timeout)
            K-->>B: "NACK / Timeout Exception"
            B-->>M: "DispatchResult.FailAndRetry(ex)"
            M-->>P: "DispatchResult.FailAndRetry(ex)"
            P-->>D: "Retry"
            D->>R: "MarkAsFailedAsync(messages, error, isDeadLetter: false)"
        else Fatal Failure (Poison Message / Schema Invalid)
            B-->>M: "DispatchResult.FailFatal(ex)"
            M-->>P: "DispatchResult.FailFatal(ex)"
            P-->>D: "Fatal"
            D->>DLQ: "InsertAsync(DeadLetterMessage)"
            D->>R: "MarkAsFailedAsync(messages, error, isDeadLetter: true)"
        end
    end
```

### Architectural Boundaries & Non-Goals

`EricksonLopez.Outbox` is strictly scoped to solve the Dual-Write Problem with maximum performance and rock-solid reliability:

- ❌ **Not an In-Process Event Bus:** In-process domain event dispatching belongs to `EricksonLopez.Mediator`.
- ❌ **Not an Event Store:** Event sourcing aggregate reconstruction is a distinct paradigm.
- ❌ **Not a Saga Orchestrator:** Complex stateful workflows belong to dedicated saga engines.
- ❌ **Not a General Job Scheduler:** `DeliverAt` provides delayed message dispatch, not recurring cron execution.
- ❌ **No Exactly-Once Guarantees:** Exactly-once messaging across heterogeneous systems is mathematically impossible without distributed locks; consumers must be idempotent (use `EricksonLopez.Inbox`).

---

## 🛡️ Best Practices & Anti-Patterns

| Scenario | ❌ Avoid | ✅ Recommended |
|---|---|---|
| **Transaction Boundary** | Opening a second DB connection or calling `outbox.StoreAsync` after `tx.Commit()` | Passing `tx.ToOutboxContext()` to `StoreAsync` and committing atomically at the end |
| **Serialization** | Relying on runtime reflection (`Newtonsoft.Json` or unconfigured `System.Text.Json`) | Using `NativeAotJsonSerializer` with compiled `JsonSerializerContext` |
| **Dispatch Table Retention**| Keeping all dispatched messages in the primary outbox table indefinitely | Enabling `DeleteOnDispatch = true` or scheduling `OutboxCleanupService` |
| **Consumer Idempotency** | Assuming message brokers will never deliver duplicate messages | Wrapping consumer handlers with `IIdempotencyChecker` / `IInboxConsumerFilter` (`IInboxStore`) |
| **High-Throughput Ingestion**| Calling `StoreAsync` in a tight loop with individual single-record inserts | Using `ReadOnlyMemory<TMessage>` batch inserts (`UNNEST` SQL batching) |
| **Dispatcher Threading** | Running unbounded `Task.Run` loops that exhaust the .NET ThreadPool | Configuring `MaxDegreeOfParallelism` on backpressure-aware `Channels` |
| **Poison Messages** | Retrying permanently invalid messages infinitely, blocking the queue | Letting fatal errors route to `IDeadLetterRepository` (DLQ) |

---

## ⚠️ Troubleshooting & Common Pitfalls

> [!CAUTION]
> Always verify that your database transaction is active and uncommitted when invoking `IOutbox.StoreAsync`. Committing before calling `StoreAsync` violates ACID guarantees and passing a null transaction triggers analyzer rule `OUTBOX007`.

### 1. Messages Persisted in Database but Never Published

- **Symptom:** `outbox_messages` rows remain stuck in `Pending` (state 0); broker receives nothing.
- **Root Cause:** The background dispatcher daemon was not registered, or the database connection in the background service is failing health checks.
- **Remedy:** Ensure `builder.Services.AddOutboxDispatcher()` is called in `Program.cs`. Inspect background service logs for connection pool exhaustion.

### 2. High Duplicate Message Volume Under Load

- **Symptom:** The consumer receives identical messages 5–10 times during traffic spikes.
- **Root Cause:** Broker publish timeout is shorter than the actual acknowledgment round-trip. The dispatcher assumes timeout failure, marks for retry, and republishes.
- **Remedy:** Increase broker socket timeout in publisher options and implement consumer-side deduplication via `EricksonLopez.Inbox` (`OUTBOX003`).

### 3. Relation "outbox_messages" Does Not Exist (`42P01`)

- **Symptom:** Application throws `PostgresException` or SQL Server error on first message store.
- **Root Cause:** Database schema migrations or initialization DDL scripts have not been executed.
- **Remedy:** If using EF Core, call `modelBuilder.ApplyOutboxEntityConfigurations()` in `OnModelCreating()` and run `dotnet ef database update`. For raw ADO.NET, execute the schema DDL scripts provided in the respective storage package docs.

### 4. `OutboxTypeNotRegisteredException`: Type not registered for alias 'X'

- **Symptom:** Dispatcher throws `OutboxTypeNotRegisteredException` when deserializing payload.
- **Root Cause:** The event class was not decorated with `[OutboxMessage("X")]` or was omitted from the `JsonSerializerContext`.
- **Remedy:** Decorate the class with `[OutboxMessage("...")]` (from `EricksonLopez.Outbox.Contracts`) and add `[JsonSerializable(typeof(YourEvent))]` to your serializer context (`OUTBOX001`, `OUTBOX013`).

### 5. High Idle CPU Usage from Background Dispatcher

- **Symptom:** Application consumes 10–20% CPU on idle pods when no messages are pending.
- **Root Cause:** Adaptive polling disabled or `MaxDegreeOfParallelism` configured excessively high.
- **Remedy:** Set `options.UseAdaptivePolling = true` (default) and adjust `MaxDegreeOfParallelism` to match available CPU cores.

---

## 🌐 Part of the EricksonLopez Ecosystem

- 🧱 [**EricksonLopez.SharedKernel**](https://github.com/ericksonlopezf/dotnet-shared-kernel) — Domain Primitives, Specifications, and Domain Events.
- ⚡ [**EricksonLopez.Result**](https://github.com/ericksonlopezf/dotnet-result) — High-Performance Struct-Based Result Pattern & Telemetry.
- 🔍 [**EricksonLopez.Specification**](https://github.com/ericksonlopezf/dotnet-specification) — Composable AOT-First Specification Pattern.
- 📬 [**EricksonLopez.Mediator**](https://github.com/ericksonlopezf/dotnet-mediator) — Zero-Allocation Compile-Time Source-Generated Mediator.
- 🛡️ [**EricksonLopez.Idempotency**](https://github.com/ericksonlopezf/dotnet-idempotency) — High-Performance Consumer & API Idempotency Framework.
- 💳 [**EricksonLopez.Transaction**](https://github.com/ericksonlopezf/dotnet-transaction) — Unified Multi-Database Transaction Management.
- 🔒 [**EricksonLopez.Concurrency**](https://github.com/ericksonlopezf/dotnet-concurrency) — Optimistic & Pessimistic Concurrency Controls.
- 🏢 [**EricksonLopez.MultiTenancy**](https://github.com/ericksonlopezf/dotnet-multitenancy) — Multi-Tenant Architecture & RLS Security.

---

## 🤝 Contributing

We welcome community contributions, bug reports, and optimizations!

### Local Development Setup

1. **Prerequisites:**
   - [.NET 10 SDK](https://dotnet.microsoft.com/download/dotnet/10.0)
   - [Docker Desktop](https://www.docker.com/products/docker-desktop/) (required for Testcontainers integration tests)

2. **Build the Solution:**
   ```bash
   dotnet build --configuration Release
   ```

3. **Run Fast Unit Tests:**
   ```bash
   dotnet test --filter "Category!=Integration" --nologo
   ```

4. **Run Full Test Suite (with Testcontainers):**
   ```bash
   dotnet test --nologo
   ```

5. **Run Stryker.NET Mutation Testing:**
   ```bash
   dotnet stryker --config-file stryker-config.json
   ```

Please review our [Contributing Guide](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/CONTRIBUTING.md), [Code of Conduct](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/CODE_OF_CONDUCT.md), and [Security Policy](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/SECURITY.md) before submitting pull requests.

---

## 📄 License

Distributed under the [MIT License](https://github.com/ericksonlopezf/dotnet-outbox/blob/main/LICENSE).  
Copyright © 2026 Erickson Lopez.
