// Copyright © Erickson Lopez. MIT License.
using System;
using EricksonLopez.Outbox.Contracts;

namespace Sample.OrderService.Domain.Aggregates.OrderAggregate;

[OutboxMessage("batch.test.v1")]
public sealed record BatchTestEvent(
    int Index,
    string Data)
{
    public Guid Id { get; init; } = Guid.NewGuid();
}
