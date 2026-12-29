// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Mediator;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Contracts;
using EricksonLopez.Outbox.MultiTenancy;
using EricksonLopez.Outbox.Retry;
using EricksonLopez.Outbox.Serialization;
using Sample.OrderService.Infrastructure;

namespace Sample.OrderService.Support;

[OutboxMessage("showcase.domain_event.v1")]
public sealed class ShowcaseDomainEvent : IEvent
{
    public EricksonLopez.Events.Identifiers.EventId EventIdentifier { get; init; } = new(Guid.NewGuid());
    public Guid Id { get; init; } = Guid.NewGuid();
    public DateTimeOffset OccurredAt { get; init; } = DateTimeOffset.UtcNow;
    public string Description { get; init; } = "Showcase domain event";

    EricksonLopez.Events.Identifiers.EventId IEvent.Id => EventIdentifier;
}

public sealed class ShowcaseDomainEventHandler : IEventHandler<ShowcaseDomainEvent>
{
    public int InvocationCount { get; private set; }

    public ValueTask HandleAsync(ShowcaseDomainEvent eventInstance, CancellationToken cancellationToken = default)
    {
        InvocationCount++;
        return ValueTask.CompletedTask;
    }
}

[OutboxMessage("showcase.notification.v1")]
public sealed class ShowcaseNotification : INotification
{
    public Guid Id { get; init; } = Guid.NewGuid();
    public string Subject { get; init; } = "OrderNotification";
}

public sealed class ShowcaseCustomSerializer : IOutboxSerializer
{
    private readonly NativeAotJsonSerializer _inner = new(OutboxJsonContext.Default);

    public ReadOnlyMemory<byte> Serialize<TMessage>(TMessage message) => _inner.Serialize(message);

    public void Serialize<TMessage>(TMessage message, IBufferWriter<byte> buffer) => _inner.Serialize(message, buffer);

    public TMessage Deserialize<TMessage>(ReadOnlySpan<byte> data) => _inner.Deserialize<TMessage>(data);
}

public sealed class ShowcaseTenantBrokerRouter : ITenantBrokerRouter
{
    public string ResolveDestination(string? tenantId, string baseDestination, string messageType)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(baseDestination);
        ArgumentException.ThrowIfNullOrWhiteSpace(messageType);
        return string.IsNullOrWhiteSpace(tenantId)
            ? baseDestination
            : $"tenants.{tenantId}.{baseDestination}";
    }
}

public sealed class ShowcaseRetryPolicy : IRetryPolicy
{
    private readonly int _maxAttempts;

    public ShowcaseRetryPolicy(int maxAttempts = 5)
    {
        _maxAttempts = maxAttempts;
    }

    public TimeSpan GetNextDelay(int currentAttempt)
    {
        var bounded = Math.Clamp(currentAttempt, 1, _maxAttempts);
        return TimeSpan.FromMilliseconds(50 * bounded);
    }

    public bool ShouldRetry(int currentAttempt, Exception exception) =>
        currentAttempt < _maxAttempts && exception is not ArgumentException;
}

public sealed record ShowcaseLinearRetryPolicy(TimeSpan StepDelay, int MaxAttempts) : RetryPolicy
{
    public override TimeSpan? GetNextDelay(int currentAttempt) =>
        currentAttempt >= MaxAttempts ? null : TimeSpan.FromTicks(StepDelay.Ticks * Math.Max(1, currentAttempt));
}
