<!-- Copyright © Erickson Lopez. MIT License. -->

# Best Practices — `EricksonLopez.Outbox` & `EricksonLopez.Inbox`

1. **Always Commit State and Outbox Together**: Call `IOutbox.StoreAsync` or `ScopedOutboxCollector.FlushBeforeCommitAsync` inside the exact same open `DbTransaction` or MongoDB `IClientSessionHandle` as your aggregate persistence.
2. **Enforce Compile-Time Native AOT Contracts**: Decorate every event with `[OutboxMessage("alias")]`, expose a `public Guid Id` (`OUTBOX001`), register it in a `JsonSerializerContext` (`OUTBOX013`), and call `options.UseGeneratedTypes(MyJsonContext.Default)`.
3. **Configure Bounded Batch Sizes & Lease Renewal**: Keep `OutboxDispatcherOptions.BatchSize` between `50` and `500`, keep `EnableAutoLeaseRenewal = true`, and never set `ReclaimTimeout` below 30 seconds (`OUTBOX011`).
4. **Use Two-Phase Lease-Fenced Inbox Deduplication**: Pair consumers with `IIdempotencyChecker` / `IInboxStore` (`TryClaimAsync` -> `CompleteAsync` / `ReleaseAsync`), and NACK/requeue on `InboxMessageInProgressException` (HTTP `409 Conflict` via `RequireIdempotency()`).
5. **Sanitize Errors & Monitor Dead-Letter Queues**: Rely on `DefaultErrorSanitizer` (or custom `IErrorSanitizer`) to redact secrets before `IDeadLetterRepository` / `IInboxDeadLetterStore` persistence, and enable `OutboxCleanupService` / `InboxCleanupBackgroundService` when retaining processed rows.
