// Copyright © Erickson Lopez. MIT License.
using System.Text.Json.Serialization;
using Sample.OrderService.Domain.Aggregates.OrderAggregate;
using Sample.OrderService.Support;

namespace Sample.OrderService.Infrastructure;

[JsonSourceGenerationOptions(
    WriteIndented = false,
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(OrderCreatedEvent))]
[JsonSerializable(typeof(OrderConfirmedEvent))]
[JsonSerializable(typeof(BatchTestEvent))]
[JsonSerializable(typeof(ShowcaseDomainEvent))]
[JsonSerializable(typeof(ShowcaseNotification))]
public partial class OutboxJsonContext : JsonSerializerContext
{
}
