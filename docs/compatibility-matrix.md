<!-- Copyright © Erickson Lopez. MIT License. -->

# Compatibility Matrix

This document outlines the compatibility between the `EricksonLopez.Outbox` core library, various message brokers, database providers, and .NET Target Framework Monikers (TFMs).

## Framework Support Policy

> [!IMPORTANT]
> **Pure `.NET 10 LTS` Runtime Floor.**
>
> All runtime, storage, broker, bridge, and testing packages target pure `.NET 10` (`net10.0` LTS) with zero legacy polyfills or `#if` multi-targeting shims. Roslyn compiler packages (`EricksonLopez.Outbox.Analyzers` and `EricksonLopez.Outbox.SourceGenerators`) target `netstandard2.0` exclusively as required by the Roslyn compiler host and Visual Studio / Rider IDE loaders.

| Framework | Type | Microsoft Support End Date | Current Status |
|---|---|---|---|
| .NET 10 (`net10.0`) | LTS | November 2028 | ✅ **Active** |
| .NET Standard 2.0 (`netstandard2.0`) | Roslyn Tooling (`Analyzers`, `SourceGenerators`) | Host IDE / SDK | ✅ **Active** |


## Package Target Frameworks

| Package Category | Packages | Target Framework | NativeAOT Ready |
|---|---|:---:|:---:|
| **Core Outbox** | `EricksonLopez.Outbox`, `EricksonLopez.Outbox.Abstractions` | `net10.0` | ✅ |
| **Standalone Inbox** | `EricksonLopez.Inbox`, `EricksonLopez.Inbox.Abstractions` | `net10.0` | ✅ |
| **Events Integration** | `EricksonLopez.Outbox.Events`, `EricksonLopez.Inbox.Events` | `net10.0` | ✅ |
| **HTTP Idempotency** | `EricksonLopez.Inbox.AspNetCore` | `net10.0` | ✅ |
| **AOT Storage Providers** | `Storage.{PostgreSql,MySql,MariaDb,Sqlite}`, `Inbox.{PostgreSql,MySql,MariaDb,Sqlite}` | `net10.0` | ✅ |
| **Non-AOT Storage Drivers** | `Storage.{SqlServer,Oracle,MongoDb}`, `Inbox.{SqlServer,Oracle}` | `net10.0` | ❌ (Driver IL/trim warnings) |
| **EF Core Providers** | `EricksonLopez.Outbox.EntityFrameworkCore`, `EricksonLopez.Inbox.EntityFrameworkCore` | `net10.0` | ❌ (EF Core reflection) |
| **AOT Broker Publishers** | `AwsSqs`, `AzureEventHubs`, `AzureServiceBus`, `Kafka`, `Nats`, `RabbitMQ`, `RedisStreams` | `net10.0` | ✅ |
| **Non-AOT Broker SDK** | `EricksonLopez.Outbox.Brokers.GooglePubSub` | `net10.0` | ❌ (`Google.Protobuf` `IL3050`) |
| **Mediator Adapter** | `EricksonLopez.Outbox.Mediator` | `net10.0` | ✅ |
| **MediatR Adapter** | `EricksonLopez.Outbox.MediatR` | `net10.0` | ❌ (Legacy non-AOT, ADR-036) |
| **Enterprise Buses** | `MassTransit`, `NServiceBus`, `Rebus`, `Brighter`, `Dapr` | `net10.0` | ❌ (Host framework reflection) |
| **Aspire, OTel & Testing** | `EricksonLopez.Outbox.Aspire`, `EricksonLopez.Outbox.OpenTelemetry`, `EricksonLopez.Outbox.Testing` | `net10.0` | ✅ |
| **Binary Serializers** | `Serialization.Protobuf`, `Serialization.MessagePack` | `net10.0` | ❌ (Dynamic reflection/emit) |
| **Source Generators** | `EricksonLopez.Outbox.SourceGenerators` | `netstandard2.0` | N/A (compile tool) |
| **Roslyn Analyzers** | `EricksonLopez.Outbox.Analyzers` | `netstandard2.0` | N/A (dev tool) |

> [!NOTE]
> **NativeAOT**: All **26** runtime packages flagged `IsAotCompatible=true` (Core Outbox, Standalone Inbox, `Events`, `Mediator`, `OpenTelemetry`, `Aspire`, `Testing`, `Inbox.AspNetCore`, PostgreSQL/MySQL/MariaDB/SQLite stores, and 7 broker publishers) pass strict `<TrimmerRootAssembly>` Native AOT publishing (`ilc.exe` `.NET 10`) with zero `IL2xxx`/`IL3xxx` warnings. Packages wrapping third-party drivers or dynamic serializers (`SqlServer`, `Oracle`, `MongoDB`, `EF Core`, `MessagePack`, `Protobuf`, `GooglePubSub`, `Dapr`, `MassTransit`, `MediatR`, `NServiceBus`, `Rebus`, `Brighter`) explicitly declare `<IsAotCompatible>false</IsAotCompatible>`.


## Database Providers Compatibility

The library supports multiple database engines via raw ADO.NET and native document storage providers.
The performance guarantees and feature sets vary slightly depending on the engine's
locking capabilities.

| Database Engine | Outbox Storage Package | Inbox Storage Package | Driver / Client | Concurrency Strategy | Recommended for Prod |
|---|---|---|---|---|:---:|
| **PostgreSQL** | `EricksonLopez.Outbox.Storage.PostgreSql` | `EricksonLopez.Inbox.PostgreSql` | `Npgsql` (`10.0.3`) | `FOR UPDATE SKIP LOCKED` | ⭐ Highly Recommended |
| **SQL Server** | `EricksonLopez.Outbox.Storage.SqlServer` | `EricksonLopez.Inbox.SqlServer` | `Microsoft.Data.SqlClient` (`7.1.0`) | `WITH (UPDLOCK, READPAST)` | ✅ Recommended |
| **MySQL** | `EricksonLopez.Outbox.Storage.MySql` | `EricksonLopez.Inbox.MySql` | `MySqlConnector` (`2.6.2`) | `FOR UPDATE SKIP LOCKED` (MySQL 8.0+) | ✅ Recommended |
| **MariaDB** | `EricksonLopez.Outbox.Storage.MariaDb` | `EricksonLopez.Inbox.MariaDb` | `MySqlConnector` (`2.6.2`) | `FOR UPDATE SKIP LOCKED` (MariaDB 10.6+) | ✅ Recommended |
| **Oracle** | `EricksonLopez.Outbox.Storage.Oracle` | `EricksonLopez.Inbox.Oracle` | `Oracle.ManagedDataAccess.Core` (`23.26.301`) | `FOR UPDATE SKIP LOCKED` (12c+) | ✅ Recommended |
| **MongoDB** | `EricksonLopez.Outbox.Storage.MongoDb` | — (Use Outbox deduplication / EF Core) | `MongoDB.Driver` (`3.12.0`) | Atomic `FindOneAndUpdate` + `IClientSessionHandle` | ✅ Recommended |
| **SQLite** | `EricksonLopez.Outbox.Storage.Sqlite` | `EricksonLopez.Inbox.Sqlite` | `Microsoft.Data.Sqlite` (`10.0.12`) | Table-level locking (WAL mode) | ⚠️ Dev/Testing Only |

## Message Brokers Compatibility

Each broker has its own dedicated package under `EricksonLopez.Outbox.Brokers.*`.

| Broker | Package | Underlying SDK | Delivery Semantics |
|---|---|---|---|
| **RabbitMQ** | `EricksonLopez.Outbox.Brokers.RabbitMQ` | `RabbitMQ.Client` `7.2.2` | At-Least-Once |
| **Apache Kafka** | `EricksonLopez.Outbox.Brokers.Kafka` | `Confluent.Kafka` `2.15.1` | At-Least-Once |
| **Azure Service Bus** | `EricksonLopez.Outbox.Brokers.AzureServiceBus` | `Azure.Messaging.ServiceBus` `7.21.0` | At-Least-Once |
| **Azure Event Hubs** | `EricksonLopez.Outbox.Brokers.AzureEventHubs` | `Azure.Messaging.EventHubs` `5.12.2` | At-Least-Once |
| **AWS SQS** | `EricksonLopez.Outbox.Brokers.AwsSqs` | `AWSSDK.SQS` `4.0.100.14` | At-Least-Once |
| **Google Pub/Sub** | `EricksonLopez.Outbox.Brokers.GooglePubSub` | `Google.Cloud.PubSub.V1` `3.38.0` | At-Least-Once |
| **NATS** | `EricksonLopez.Outbox.Brokers.Nats` | `NATS.Client.Core` `3.2.0` | At-Least-Once |
| **Redis Streams** | `EricksonLopez.Outbox.Brokers.RedisStreams` | `StackExchange.Redis` `3.3.1` | At-Least-Once |

## ORM and Data Access Compatibility

| ORM / Library | Integration Package | Performance Profile |
|---|---|---|
| **Entity Framework Core** | `EricksonLopez.Outbox.EntityFrameworkCore`<br/>`EricksonLopez.Inbox.EntityFrameworkCore` | Excellent developer experience, standard `DbContext` integration, slightly higher memory overhead (non-AOT). |
| **Raw ADO.NET** | `EricksonLopez.Outbox.Storage.*` | Maximum throughput, zero-allocation hot paths, pure ADO.NET with no ORM overhead. |
| **MongoDB Document** | `EricksonLopez.Outbox.Storage.MongoDb` | Native BSON document mapping with transactional session support. |

## Framework Integrations

| Framework | Integration Package | Description |
|---|---|---|
| **MassTransit** | `EricksonLopez.Outbox.MassTransit` | `MassTransitBrokerPublisher` adapter and `InboxIdempotencyFilter` for MassTransit consumers. |
| **EricksonLopez.Mediator** | `EricksonLopez.Outbox.Mediator` | High-performance NativeAOT notification handler routing to transactional outbox. |
| **MediatR (Legacy)** | `EricksonLopez.Outbox.MediatR` | Legacy MediatR adapter (deprecated in favor of source-generated Mediator, see ADR-036). |
| **NServiceBus** | `EricksonLopez.Outbox.NServiceBus` | Outgoing pipeline behavior and feature integration for NServiceBus endpoints. |
| **Rebus** | `EricksonLopez.Outbox.Rebus` | Rebus outgoing step and decorator integration for transactional message routing. |
| **Paramore.Brighter** | `EricksonLopez.Outbox.Brighter` | Command processor message producer adapter for Paramore.Brighter pipelines. |
| **Dapr Pub/Sub** | `EricksonLopez.Outbox.Dapr` | Cloud-Native Dapr Pub/Sub broker publisher. |
| **.NET Aspire** | `EricksonLopez.Outbox.Aspire` | Host builder component integrating OpenTelemetry metrics, tracing, and health checks for Aspire applications. |
| **Inbox & Idempotency** | `EricksonLopez.Inbox`<br/>`EricksonLopez.Inbox.AspNetCore`<br/>`EricksonLopez.Inbox.Events` | Standalone two-phase consumer deduplication engine, event handler wrapper, and ASP.NET Core `Idempotency-Key` endpoint filter. |

## Binary Serializers

| Serializer | Package | Features |
|---|---|---|
| **Protobuf** | `EricksonLopez.Outbox.Serialization.Protobuf` | Ultra-compact binary serialization using protobuf-net. |
| **MessagePack** | `EricksonLopez.Outbox.Serialization.MessagePack` | High-speed binary serialization with optional LZ4 compression. |

