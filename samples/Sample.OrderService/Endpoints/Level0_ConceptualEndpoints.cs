// Copyright © Erickson Lopez. MIT License.
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;

namespace Sample.OrderService.Endpoints;

public static class Level0_ConceptualEndpoints
{
    private static readonly string[] Advantages =
    [
        "Atomic persistence of state + outbox message in a single ACID transaction",
        "Zero-reflection Native AOT serialization via [OutboxMessage] source generation",
        "Adaptive polling with manual wakeup (IPollerWakeup) and crash recovery reclamation",
        "Built-in Inbox deduplication and Dead-Letter Queue (DLQ) management"
    ];

    private static readonly string[] TradeOffs =
    [
        "At-least-once delivery semantics require idempotent consumers or Inbox deduplication",
        "Requires outbox/inbox table storage in the transactional database"
    ];

    public static void MapLevel0Conceptual(this IEndpointRouteBuilder app)
    {
        app.MapGet("/api/level0/conceptual", () => Results.Ok(new
        {
            library = "EricksonLopez.Outbox",
            problemSolved = "Eliminates the dual-write anomaly between database state persistence and message broker publication.",
            invariant = "A business event that is part of a domain transaction must never be decoupled from the persistence of the state that originated it.",
            advantages = Advantages,
            tradeOffs = TradeOffs
        }))
        .WithSummary("Level 0 - Conceptual Overview & Dual-Write Invariant")
        .WithTags("Level 0 — Conceptual");
    }
}
