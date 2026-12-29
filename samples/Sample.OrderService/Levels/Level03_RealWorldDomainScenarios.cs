// Copyright © Erickson Lopez. MIT License.
using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Mediator;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Events;
using EricksonLopez.Outbox.Mediator;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Serialization;
using EricksonLopez.Outbox.Testing;
using Sample.OrderService.Domain.Aggregates.OrderAggregate;
using Sample.OrderService.Infrastructure;
using Sample.OrderService.Support;

namespace Sample.OrderService.Levels;

public sealed class Level03_RealWorldDomainScenarios : ILevel
{
    public int LevelNumber => 3;
    public string Title => "Real-World Domain Scenarios & CloudEvents v1.0 Mapping";

    public async Task RunAsync()
    {
        var store = new InMemoryOutboxStore();
        var fakeTx = new OutboxTransactionContext(new object(), new object());

        // 1. EricksonLopez.Mediator notification bridge
        var notificationHandler = new OutboxNotificationHandler<ShowcaseNotification>(store, fakeTx);
        await notificationHandler.Handle(new ShowcaseNotification { Subject = "OrderPlaced" }, CancellationToken.None);

        // 2. EricksonLopez.Events publisher with AmbientOutboxTransactionProvider
        var accessor = new AmbientOutboxTransactionContextAccessor();
        using (accessor.BeginScope(fakeTx))
        {
            var txProvider = new AmbientOutboxTransactionProvider(accessor);
            var eventPublisher = new OutboxEventPublisher(store, txProvider);
            await eventPublisher.PublishAsync(new ShowcaseDomainEvent { Description = "InvoiceIssued" }, CancellationToken.None);
        }

        // NullOutboxTransactionProvider verification
        _ = NullOutboxTransactionProvider.Instance.CurrentTransaction;

        // 3. CloudEvents v1.0 Native AOT envelope (EricksonLopez.Outbox)
        var serializer = new NativeAotJsonSerializer(OutboxJsonContext.Default);
        var orderEvent = new OrderCreatedEvent(Guid.NewGuid(), "CUST-CE", 350m, DateTimeOffset.UtcNow);
        var payload = serializer.Serialize(orderEvent);
        var outboxMessage = new OutboxMessage(
            orderEvent.Id,
            "order.created.v1",
            payload,
            "corr-ce-1",
            "cause-ce-1",
            "{}"u8.ToArray(),
            DateTimeOffset.UtcNow,
            null,
            null,
            OutboxMessageStatus.Pending,
            0,
            null)
        {
            TenantId = "tenant-ce",
            CompanyId = "comp-ce"
        };

        var envelope = outboxMessage.ToCloudEventEnvelope(source: "urn:ericksonlopez:orders");
        byte[] ceBytes = outboxMessage.ToCloudEventJsonBytes(source: "urn:ericksonlopez:orders");
        var decodedEnvelope = OutboxCloudEventExtensions.DeserializeCloudEventEnvelope(ceBytes);
        OutboxMessage roundTripped = decodedEnvelope.ToOutboxMessage();

        // 4. EricksonLopez.Events.CloudEvents bridge (EricksonLopez.Outbox.Events)
        var cloudEvent = outboxMessage.ToCloudEvent(new Uri("urn:ericksonlopez:orders"));
        var binaryCloudEvent = outboxMessage.ToBinaryCloudEvent(new Uri("urn:ericksonlopez:orders"));
        byte[] contractBytes = outboxMessage.ToCloudEventsContractJsonBytes(new Uri("urn:ericksonlopez:orders"));
        OutboxMessage fromJsonCe = cloudEvent.ToOutboxMessage();
        var typedCloudEvent = new EricksonLopez.Events.CloudEvents.CloudEvent<OrderCreatedEvent>(
            id: orderEvent.Id.ToString("D"),
            source: new Uri("urn:ericksonlopez:orders"),
            type: "order.created.v1",
            data: orderEvent);
        OutboxMessage fromTypedCe = typedCloudEvent.ToOutboxMessage(OutboxJsonContext.Default.OrderCreatedEvent);
        await store.StoreCloudEventAsync(typedCloudEvent, fakeTx, deliverAt: null, CancellationToken.None);

        if (envelope.Type != "order.created.v1" || roundTripped.MessageType != "order.created.v1" ||
            binaryCloudEvent.Data.Length == 0 || contractBytes.Length == 0 ||
            fromJsonCe.MessageType != "order.created.v1" || fromTypedCe.MessageType != "order.created.v1")
        {
            throw new InvalidOperationException("CloudEvents round-trip verification failed.");
        }

        Console.WriteLine($"[Level 03] Verified Mediator, Events, and CloudEvents v1.0 round-trips (bytes={ceBytes.Length}/{contractBytes.Length}).");
    }
}
