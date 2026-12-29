// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox;
using EricksonLopez.Inbox.Persistence;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Routing;
using Npgsql;

namespace Sample.OrderService.Endpoints;

public static class Level10_InboxIdempotencyEndpoints
{
    public static void MapLevel10InboxIdempotency(this IEndpointRouteBuilder app)
    {
        app.MapPost("/api/level10/inbox-check", async (
            [FromBody] EventPayload payload,
            [FromServices] IIdempotencyChecker idempotencyChecker,
            [FromServices] NpgsqlDataSource dataSource,
            CancellationToken ct) =>
        {
            await using var conn = await dataSource.OpenConnectionAsync(ct);
            await using var tx = await conn.BeginTransactionAsync(ct);
            var inboxTx = tx.ToInboxContext();

            var processed = await idempotencyChecker.ExecuteIdempotentlyAsync(
                messageId: payload.EventId.ToString(),
                consumerName: "Level10Consumer-v1",
                handler: _ => ValueTask.CompletedTask,
                transaction: inboxTx,
                cancellationToken: ct);

            if (!processed)
            {
                await tx.RollbackAsync(ct);
                return Results.Ok(new
                {
                    processed = false,
                    message = "Level 10a: Event IGNORED — already completed (two-phase idempotency).",
                    eventId = payload.EventId
                });
            }

            await tx.CommitAsync(ct);

            return Results.Ok(new
            {
                processed = true,
                message = "Level 10a: Event PROCESSED and finalized in two-phase Inbox atomically.",
                eventId = payload.EventId
            });
        })
        .WithSummary("Level 10a - IIdempotencyChecker.ExecuteIdempotentlyAsync(): two-phase atomic execution")
        .WithTags("Level 10 — Inbox Pattern");

        app.MapPost("/api/level10/inbox-skip-check", async (
            [FromBody] EventPayload payload,
            [FromServices] IIdempotencyChecker idempotencyChecker,
            CancellationToken ct) =>
        {
            var shouldSkip = await idempotencyChecker.HasProcessedAsync(
                messageId: payload.EventId.ToString(),
                consumerName: "Level10Consumer-v1",
                cancellationToken: ct);

            return Results.Ok(new
            {
                shouldSkip,
                message = shouldSkip
                    ? "Level 10b: The message has already reached Completed status."
                    : "Level 10b: The message has not yet been completed."
            });
        })
        .WithSummary("Level 10b - IIdempotencyChecker.HasProcessedAsync(): idempotency query")
        .WithTags("Level 10 — Inbox Pattern");

        app.MapGet("/api/level10/inbox-options", () =>
        {
            return Results.Ok(new
            {
                description = "Two-Phase Unified InboxOptions and attributes of EricksonLopez.Inbox (v5.0.0).",
                options = new[]
                {
                    new { property = "RetentionPeriod", defaultValue = "7 days", description = "How long completed inbox records are retained before background purging." },
                    new { property = "ClaimLeaseDuration", defaultValue = "5 minutes", description = "Lease duration for InProgress claims before an abandoned worker claim can be stolen." },
                    new { property = "CleanupInterval", defaultValue = "1 hour", description = "Frequency of InboxCleanupBackgroundService sweeps." },
                }
            });
        })
        .WithSummary("Level 10c - InboxOptions + [IdempotentConsumer] + [InboxConsumer]")
        .WithTags("Level 10 — Inbox Pattern");
    }

    public record EventPayload(Guid EventId);
}
