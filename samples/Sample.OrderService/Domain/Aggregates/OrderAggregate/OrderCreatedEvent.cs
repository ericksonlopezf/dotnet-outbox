// Copyright © Erickson Lopez. MIT License.
using System;
using System.Text.Json.Serialization;
using EricksonLopez.Outbox.Contracts;

namespace Sample.OrderService.Domain.Aggregates.OrderAggregate;

[OutboxMessage("order.created.v1")]
public sealed record OrderCreatedEvent(
    Guid EventId,
    string CustomerId,
    decimal Total,
    DateTimeOffset OccurredOn)
{
    [JsonIgnore]
    public Guid Id => EventId;
}
