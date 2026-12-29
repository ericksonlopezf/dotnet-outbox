<!-- Copyright © Erickson Lopez. MIT License. -->

# Frequently Asked Questions (FAQ) — `EricksonLopez.Outbox` & `EricksonLopez.Inbox`

## FAQ

### 1. How does `EricksonLopez.Outbox` guarantee at-least-once delivery?
By persisting `OutboxMessage` records within the same ACID database transaction as your domain aggregate state changes, then dispatching pending messages asynchronously via `OutboxDispatcherBackgroundService` (with monotonic `FencingToken` lease protection) or `ManualOutboxDispatcher`.

### 2. How do consumers handle duplicate or concurrent deliveries?
Pair `EricksonLopez.Outbox` with `EricksonLopez.Inbox` (`IInboxStore` / `IIdempotencyChecker` / `IInboxConsumerFilter`) so incoming messages are claimed atomically via two-phase lease fencing (`TryClaimAsync` -> `CompleteAsync` / `ReleaseAsync`).

### 3. What happens when a message exceeds `MaxRetryCount`?
It transitions to `OutboxMessageStatus.DeadLettered` (`state = 4`) and is moved to `IDeadLetterRepository` (after credential redaction via `IErrorSanitizer`) for inspection, cleanup, or replay.
