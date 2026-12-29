<!-- Copyright © Erickson Lopez. MIT License. -->

# Roslyn Analyzers & Source Generators Reference — EricksonLopez.Outbox

Compile-time diagnostics emitted by `EricksonLopez.Outbox.Analyzers` (`OUTBOX001`–`OUTBOX013`) and `EricksonLopez.Outbox.SourceGenerators` (`OUTBOXSG001`–`OUTBOXSG003`).

---

## Diagnostic Summary

| Rule ID | Component | Severity | Category |
|---|---|---|---|
| [`OUTBOX001`](#outbox001) | `OutboxMessageAnalyzer` | Error | Design |
| [`OUTBOX002`](#outbox002) | `OutboxMessageAnalyzer` | Error | Usage |
| [`OUTBOX003`](#outbox003) | `OutboxMessageAnalyzer` | Warning | Reliability |
| [`OUTBOX004`](#outbox004) | `OutboxMessageAnalyzer` | Warning | Configuration |
| [`OUTBOX005`](#outbox005) | `OutboxMessageAnalyzer` | Error | Configuration |
| [`OUTBOX006`](#outbox006) | `OutboxMessageAnalyzer` | Warning | Usage |
| [`OUTBOX007`](#outbox007) | `OutboxMessageAnalyzer` | Warning | Reliability |
| [`OUTBOX008`](#outbox008) | `OutboxMessageAnalyzer` | Error | Usage |
| [`OUTBOX009`](#outbox009) | `OutboxMessageAnalyzer` | Warning | Configuration |
| [`OUTBOX010`](#outbox010) | `TransactionRequiredAnalyzer` | Error | Usage |
| [`OUTBOX011`](#outbox011) | `OutboxMessageAnalyzer` | Warning | Reliability |
| [`OUTBOX012`](#outbox012) | `OutboxMessageAnalyzer` | Error | Reliability |
| [`OUTBOX013`](#outbox013) | `OutboxMessageAnalyzer` | Error | Configuration |
| [`OUTBOXSG001`](#outboxsg001) | `OutboxTypeMappingGenerator` | Error | Design |
| [`OUTBOXSG002`](#outboxsg002) | `OutboxTypeMappingGenerator` | Error | Design |
| [`OUTBOXSG003`](#outboxsg003) | `OutboxTypeMappingGenerator` | Warning | Design |

---

### OUTBOX001

- **Title:** Message type missing `Guid Id` property
- **Remediation:** Add an explicit public `Guid Id` property to the `[OutboxMessage]` type.

### OUTBOX002

- **Title:** Missing `[OutboxMessage]` attribute
- **Remediation:** Decorate every message stored via `IOutbox` with `[OutboxMessage("alias")]`.

### OUTBOX003

- **Title:** Consumer is not idempotent
- **Remediation:** Decorate message handlers with `[InboxConsumer]` and wire `EricksonLopez.Inbox`.

### OUTBOX004

- **Title:** Potentially infinite retry configuration
- **Remediation:** Configure `MaxAttempts` within a bounded finite range (for example, `1`–`50`).

### OUTBOX005

- **Title:** Missing serializer in Outbox options
- **Remediation:** Register a source-generated `JsonSerializerContext` or Native AOT serializer inside `AddOutbox(...)`.

### OUTBOX006

- **Title:** `IIntegrationEvent` implementer missing `[OutboxMessage]` attribute
- **Remediation:** Annotate `IIntegrationEvent` implementations stored via Outbox with `[OutboxMessage("alias")]`.

### OUTBOX007

- **Title:** `StoreAsync` called without a transaction
- **Remediation:** Pass a non-null `IOutboxTransactionContext` so business state and outbox writes share a single ACID transaction.

### OUTBOX008

- **Title:** Outbox message builder abandoned
- **Remediation:** Terminate every `OutboxMessageBuilder<TMessage>` chain with `.StoreAsync(...)`.

### OUTBOX009

- **Title:** `MaxRetryCount` set to `0`
- **Remediation:** Configure a positive `MaxRetryCount` when transient retry recovery is expected.

### OUTBOX010

- **Title:** `StoreAsync` called without a transaction in the fluent builder
- **Remediation:** Chain `.WithTransaction(...)` or `.WithAmbientTransaction(...)` before `.StoreAsync(...)`.

### OUTBOX011

- **Title:** Stale lease timeout configured too low
- **Remediation:** Configure `ReclaimTimeout` to at least 30 seconds to avoid premature lease stealing.

### OUTBOX012

- **Title:** `IBrokerPublisher` returns `default(DispatchResult)`
- **Remediation:** Always return `DispatchResult.Ok()`, `DispatchResult.FailAndRetry(...)`, or `DispatchResult.FailFatal(...)`.

### OUTBOX013

- **Title:** Message type not registered for AOT JSON serialization
- **Remediation:** Add `[JsonSerializable(typeof(TMessage))]` on your `JsonSerializerContext`.

### OUTBOXSG001

- **Title:** Duplicate Outbox Message Alias
- **Remediation:** Assign a globally unique alias string in each `[OutboxMessage("alias")]` attribute.

### OUTBOXSG002

- **Title:** Invalid Outbox Message Type
- **Remediation:** Use non-generic, non-static, accessible concrete classes or records for `[OutboxMessage]` types.

### OUTBOXSG003

- **Title:** No Outbox Message Types Found
- **Remediation:** Annotate at least one message type with `[OutboxMessage("alias")]` or suppress intentionally in non-message assemblies.
