// Copyright © Erickson Lopez. MIT License.
using System;
using System.Text.Json.Serialization;
using EricksonLopez.Outbox.Contracts;

namespace Sample.OrderService.Domain.Aggregates.OrderAggregate;

[OutboxMessage("order.confirmed.v1")]
public sealed record OrderConfirmedEvent(
    Guid EventId,
    DateTimeOffset OccurredOn)
{
    [JsonIgnore]
    public Guid Id => EventId;
}
