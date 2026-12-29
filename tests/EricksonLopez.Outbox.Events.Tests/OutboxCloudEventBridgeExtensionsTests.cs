// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Events.CloudEvents;
using EricksonLopez.Events.CloudEvents.Serialization;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Events.Envelopes;
using EricksonLopez.Events.Identifiers;
using EricksonLopez.Events.Metadata;
using EricksonLopez.Outbox.Contracts;
using EricksonLopez.Outbox.Events;
using EricksonLopez.Outbox.Persistence;
using NSubstitute;
using Xunit;
using EventId = EricksonLopez.Events.Identifiers.EventId;

namespace EricksonLopez.Outbox.Events.Tests;

[Trait("Category", "Unit")]
public sealed partial class OutboxCloudEventBridgeExtensionsTests
{
    [OutboxMessage("orders.cloud.v1")]
    private sealed record CloudOrderEvent(string OrderId, decimal Amount) : IIntegrationEvent
    {
        public EventId Id { get; init; } = EventId.New();
        public DateTimeOffset OccurredAt { get; init; } = DateTimeOffset.UtcNow;
    }

    [JsonSerializable(typeof(CloudOrderEvent))]
    private sealed partial class TestCloudOrderJsonContext : JsonSerializerContext
    {
    }

    private sealed record EnvelopeOrderEvent(
        EventId Id,
        EventType Type,
        EventVersion Version,
        DateTimeOffset OccurredAt,
        EventMetadata Metadata) : IEvent, IEventEnvelope
    {
        public object GetPayload() => this;
    }

    [Fact]
    public void ToCloudEvent_JsonOutboxMessage_MapsToCloudEventContract()
    {
        var msg = new OutboxMessage(
            Id: Guid.Parse("019378a0-0000-7000-8000-000000000099"),
            MessageType: "orders.cloud.v1",
            Payload: "{\"orderId\":\"ORD-77\",\"amount\":42.0}"u8.ToArray(),
            CorrelationId: "corr-99",
            CausationId: "caus-99",
            Headers: "{\"ce-source\":\"https://api.example.com/orders\",\"x-region\":\"eu-west\"}"u8.ToArray(),
            CreatedAt: new DateTimeOffset(2026, 12, 16, 12, 0, 0, TimeSpan.Zero),
            ProcessedAt: null,
            DeliverAt: null,
            Status: OutboxMessageStatus.Pending,
            RetryCount: 0,
            Error: null)
        {
            TenantId = "tenant-99",
            CompanyId = "company-99"
        };

        var ce = msg.ToCloudEvent(subject: "order/ORD-77", dataSchema: new Uri("https://schemas.example.com/order.json"));

        ce.SpecVersion.Should().Be("1.0");
        ce.Id.Should().Be("019378a0-0000-7000-8000-000000000099");
        ce.Source.Should().Be(new Uri("https://api.example.com/orders"));
        ce.Type.Should().Be("orders.cloud.v1");
        ce.Subject.Should().Be("order/ORD-77");
        ce.DataSchema.Should().Be(new Uri("https://schemas.example.com/order.json"));
        ce.CorrelationId.Should().Be("corr-99");
        ce.CausationId.Should().Be("caus-99");
        ce.TenantId.Should().Be("tenant-99");
        ce.Data.GetProperty("orderId").GetString().Should().Be("ORD-77");
        ce.ExtensionAttributes.Should().ContainKey("companyid");
        ce.ExtensionAttributes!["companyid"].Should().Be("company-99");

        var roundTrippedBytes = msg.ToCloudEventsContractJsonBytes();
        var deserialized = JsonSerializer.Deserialize(
            roundTrippedBytes,
            CloudEventsJsonSerializerContext.Default.CloudEventJsonElement);
        deserialized.Should().NotBeNull();
        deserialized!.Id.Should().Be(ce.Id);

        var restoredMsg = deserialized.ToOutboxMessage();
        restoredMsg.Id.Should().Be(msg.Id);
        restoredMsg.MessageType.Should().Be("orders.cloud.v1");
        restoredMsg.TenantId.Should().Be("tenant-99");
        restoredMsg.CompanyId.Should().Be("company-99");
    }

    [Fact]
    public void ToBinaryCloudEvent_OpaquePayload_SetsDataBase64()
    {
        byte[] rawBytes = [0x10, 0x20, 0x30];
        var msg = new OutboxMessage(
            Id: Guid.NewGuid(),
            MessageType: "binary.blob.v1",
            Payload: rawBytes,
            CorrelationId: null,
            CausationId: null,
            Headers: ReadOnlyMemory<byte>.Empty,
            CreatedAt: DateTimeOffset.UtcNow,
            ProcessedAt: null,
            DeliverAt: null,
            Status: OutboxMessageStatus.Pending,
            RetryCount: 0,
            Error: null);

        var ce = msg.ToBinaryCloudEvent(new Uri("urn:binary:test"));

        ce.DataBase64.Should().Equal(rawBytes);
        ce.DataContentType.Should().Be("application/octet-stream");
    }

    [Fact]
    public async Task StoreCloudEventAsync_ValidCloudEvent_PreservesEnvelopeMetadataInOutbox()
    {
        var outbox = Substitute.For<IOutbox>();
        var tx = Substitute.For<IOutboxTransactionContext>();
        var payload = new CloudOrderEvent("ORD-CE-1", 120m);
        var ce = new CloudEvent<CloudOrderEvent>(
            id: payload.Id.ToString(),
            source: new Uri("https://checkout.example.com"),
            type: "orders.cloud.v1",
            data: payload,
            time: payload.OccurredAt,
            dataContentType: "application/json",
            dataSchema: null,
            correlationId: "corr-ce",
            causationId: "caus-ce",
            tenantId: "tenant-ce",
            extensionAttributes: new Dictionary<string, object?> { ["companyid"] = "company-ce" },
            subject: "order/1");

        await outbox.StoreCloudEventAsync(ce, tx, deliverAt: null, CancellationToken.None);

        await outbox.Received(1).StoreAsync(
            payload,
            tx,
            Arg.Is<OutboxMessageMetadata>(m =>
                m.MessageType == "orders.cloud.v1" &&
                m.CorrelationId == "corr-ce" &&
                m.CausationId == "caus-ce" &&
                m.TenantId == "tenant-ce" &&
                m.CompanyId == "company-ce" &&
                m.GetValue("ce-source") == "https://checkout.example.com/" &&
                m.GetValue("ce-subject") == "order/1"),
            null,
            CancellationToken.None);
    }

    [Fact]
    public async Task OutboxEventPublisher_EnvelopeEvent_PreservesCorrelationCausationTenantAndSource()
    {
        var outbox = Substitute.For<IOutbox>();
        var txProvider = Substitute.For<IOutboxTransactionProvider>();
        var tx = Substitute.For<IOutboxTransactionContext>();
        txProvider.CurrentTransaction.Returns(tx);

        var sut = new OutboxEventPublisher(outbox, txProvider);
        var metadata = new EventMetadataBuilder()
            .WithSource("https://events.example.com")
            .WithCorrelationId(CorrelationId.From("corr-env"))
            .WithCausationId(CausationId.From("caus-env"))
            .WithTenantId(TenantId.From("tenant-env"))
            .WithHeader("x-trace-tag", "alpha")
            .Build();

        var evt = new EnvelopeOrderEvent(
            EventId.New(),
            EventType.From("orders.envelope.v1"),
            EventVersion.V1,
            DateTimeOffset.UtcNow,
            metadata);

        await sut.PublishAsync(evt);

        await outbox.Received(1).StoreAsync(
            evt,
            tx,
            Arg.Is<OutboxMessageMetadata>(m =>
                m.CorrelationId == "corr-env" &&
                m.CausationId == "caus-env" &&
                m.TenantId == "tenant-env" &&
                m.GetValue("ce-source") == "https://events.example.com" &&
                m.GetValue("x-trace-tag") == "alpha"),
            null,
            CancellationToken.None);
    }

    [Fact]
    public void ToBinaryCloudEvent_NullMessage_ThrowsArgumentNullException()
    {
        Action act = () => ((OutboxMessage)null!).ToBinaryCloudEvent();
        act.Should().Throw<ArgumentNullException>().WithParameterName("message");
    }

    [Fact]
    public void ToBinaryCloudEvent_InvalidSourceHeader_FallsBackToDefaultOrUrn()
    {
        var msg = new OutboxMessage(
            Id: Guid.NewGuid(),
            MessageType: "Binary.Blob.V1",
            Payload: new byte[] { 0x01, 0x02 },
            CorrelationId: null,
            CausationId: null,
            Headers: "{\"ce-source\":\"http://[::1:bad\"}"u8.ToArray(),
            CreatedAt: DateTimeOffset.UtcNow,
            ProcessedAt: null,
            DeliverAt: null,
            Status: OutboxMessageStatus.Pending,
            RetryCount: 0,
            Error: null);

        var withDefault = msg.ToBinaryCloudEvent(new Uri("urn:fallback:binary"));
        withDefault.Source.Should().Be(new Uri("urn:fallback:binary"));

        var withoutDefault = msg.ToBinaryCloudEvent(defaultSource: null);
        withoutDefault.Source.Should().Be(new Uri("urn:outbox:binary.blob.v1"));
    }

    [Fact]
    public void ToOutboxMessage_NullCloudEvent_ThrowsArgumentNullException()
    {
        Action act = () => ((CloudEvent<JsonElement>)null!).ToOutboxMessage();
        act.Should().Throw<ArgumentNullException>().WithParameterName("cloudEvent");
    }

    [Fact]
    public void ToOutboxMessageGeneric_NullArguments_ThrowArgumentNullException()
    {
        var data = new CloudOrderEvent("ORD-NULL", 10m);
        var ce = new CloudEvent<CloudOrderEvent>(
            id: Guid.NewGuid().ToString(),
            source: new Uri("https://checkout.example.com"),
            type: "orders.cloud.v1",
            data: data,
            time: null,
            dataContentType: "application/json",
            dataSchema: null,
            correlationId: null,
            causationId: null,
            tenantId: null,
            extensionAttributes: null,
            subject: null);

        Action nullCe = () => ((CloudEvent<CloudOrderEvent>)null!).ToOutboxMessage(TestCloudOrderJsonContext.Default.CloudOrderEvent);
        nullCe.Should().Throw<ArgumentNullException>().WithParameterName("cloudEvent");

        Action nullTypeInfo = () => ce.ToOutboxMessage((JsonTypeInfo<CloudOrderEvent>)null!);
        nullTypeInfo.Should().Throw<ArgumentNullException>().WithParameterName("dataTypeInfo");
    }

    [Fact]
    public void ToOutboxMessageGeneric_ValidCloudEventWithExtensionsAndNullTime_MapsAllAttributesAndPayload()
    {
        var data = new CloudOrderEvent("ORD-TYPED", 55.5m);
        using var jsonDoc = JsonDocument.Parse("{\"s\":\"hello\",\"n\":42,\"t\":true,\"f\":false,\"nil\":null}");
        var root = jsonDoc.RootElement;

        var extensions = new Dictionary<string, object?>
        {
            ["companyid"] = "comp-typed",
            ["bool_t"] = true,
            ["bool_f"] = false,
            ["je_t"] = root.GetProperty("t"),
            ["je_f"] = root.GetProperty("f"),
            ["je_nil"] = root.GetProperty("nil"),
            ["je_undef"] = default(JsonElement),
            ["je_s"] = root.GetProperty("s"),
            ["je_n"] = root.GetProperty("n"),
            ["int_val"] = 99,
            ["null_val"] = null
        };

        var before = DateTimeOffset.UtcNow.AddSeconds(-1);
        var ce = new CloudEvent<CloudOrderEvent>(
            id: "non-guid-id-123",
            source: new Uri("https://orders.example.com/api"),
            type: "orders.cloud.v1",
            data: data,
            time: null,
            dataContentType: "application/cloudevents+json",
            dataSchema: new Uri("https://schemas.example.com/typed.json"),
            correlationId: "corr-t",
            causationId: "caus-t",
            tenantId: "tenant-t",
            extensionAttributes: extensions,
            subject: "order/ORD-TYPED");

        var msg = ce.ToOutboxMessage(TestCloudOrderJsonContext.Default.CloudOrderEvent);
        var after = DateTimeOffset.UtcNow.AddSeconds(1);

        msg.Id.Should().NotBe(Guid.Empty);
        msg.CreatedAt.Should().BeOnOrAfter(before).And.BeOnOrBefore(after);
        msg.MessageType.Should().Be("orders.cloud.v1");
        msg.TenantId.Should().Be("tenant-t");
        msg.CompanyId.Should().Be("comp-typed");

        var payloadText = Encoding.UTF8.GetString(msg.Payload.Span);
        payloadText.Should().Contain("ORD-TYPED");

        using var headerDoc = JsonDocument.Parse(msg.Headers);
        var headers = headerDoc.RootElement;
        headers.GetProperty("ce-specversion").GetString().Should().Be("1.0");
        headers.GetProperty("ce-id").GetString().Should().Be("non-guid-id-123");
        headers.GetProperty("ce-source").GetString().Should().Be("https://orders.example.com/api");
        headers.GetProperty("ce-subject").GetString().Should().Be("order/ORD-TYPED");
        headers.GetProperty("ce-datacontenttype").GetString().Should().Be("application/cloudevents+json");
        headers.GetProperty("ce-dataschema").GetString().Should().Be("https://schemas.example.com/typed.json");
        headers.GetProperty("bool_t").GetString().Should().Be("true");
        headers.GetProperty("bool_f").GetString().Should().Be("false");
        headers.GetProperty("je_t").GetString().Should().Be("true");
        headers.GetProperty("je_f").GetString().Should().Be("false");
        headers.GetProperty("je_s").GetString().Should().Be("hello");
        headers.GetProperty("je_n").GetString().Should().Be("42");
        headers.GetProperty("int_val").GetString().Should().Be("99");
        headers.TryGetProperty("je_nil", out _).Should().BeFalse();
        headers.TryGetProperty("je_undef", out _).Should().BeFalse();
        headers.TryGetProperty("null_val", out _).Should().BeFalse();
    }

    [Fact]
    public void ToOutboxMessageGeneric_BlankDataContentTypeAndNoExtensions_OmitsOptionalHeaders()
    {
        var data = new CloudOrderEvent("ORD-MIN", 10m);
        var ce = new CloudEvent<CloudOrderEvent>(
            id: Guid.NewGuid().ToString(),
            source: new Uri("https://orders.example.com/min"),
            type: "orders.cloud.v1",
            data: data,
            time: null,
            dataContentType: "   ",
            dataSchema: null,
            correlationId: null,
            causationId: null,
            tenantId: null,
            extensionAttributes: null,
            subject: null);

        var msg = ce.ToOutboxMessage(TestCloudOrderJsonContext.Default.CloudOrderEvent);
        msg.CompanyId.Should().BeNull();

        using var headerDoc = JsonDocument.Parse(msg.Headers);
        var headers = headerDoc.RootElement;
        headers.TryGetProperty("ce-datacontenttype", out _).Should().BeFalse();
        headers.TryGetProperty("ce-dataschema", out _).Should().BeFalse();
    }

    [Fact]
    public async Task StoreCloudEventAsync_NullArguments_ThrowArgumentNullException()
    {
        var outbox = Substitute.For<IOutbox>();
        var tx = Substitute.For<IOutboxTransactionContext>();
        var data = new CloudOrderEvent("ORD-1", 10m);
        var ce = new CloudEvent<CloudOrderEvent>(
            id: Guid.NewGuid().ToString(),
            source: new Uri("https://checkout.example.com"),
            type: "orders.cloud.v1",
            data: data,
            time: null,
            dataContentType: "application/json",
            dataSchema: null,
            correlationId: null,
            causationId: null,
            tenantId: null,
            extensionAttributes: null,
            subject: null);

        Func<Task> nullOutbox = async () => await ((IOutbox)null!).StoreCloudEventAsync(ce, tx);
        (await nullOutbox.Should().ThrowExactlyAsync<ArgumentNullException>()).WithParameterName("outbox");

        Func<Task> nullCe = async () => await outbox.StoreCloudEventAsync<CloudOrderEvent>(null!, tx);
        (await nullCe.Should().ThrowExactlyAsync<ArgumentNullException>()).WithParameterName("cloudEvent");

        Func<Task> nullTx = async () => await outbox.StoreCloudEventAsync(ce, null!);
        (await nullTx.Should().ThrowExactlyAsync<ArgumentNullException>()).WithParameterName("transaction");
    }

    [Fact]
    public async Task StoreCloudEventAsync_WithoutExtensions_LeavesCompanyIdNull()
    {
        var outbox = Substitute.For<IOutbox>();
        var tx = Substitute.For<IOutboxTransactionContext>();
        var data = new CloudOrderEvent("ORD-NOEXT", 10m);
        var ce = new CloudEvent<CloudOrderEvent>(
            id: Guid.NewGuid().ToString(),
            source: new Uri("https://checkout.example.com"),
            type: "orders.cloud.v1",
            data: data,
            time: null,
            dataContentType: "application/json",
            dataSchema: null,
            correlationId: null,
            causationId: null,
            tenantId: null,
            extensionAttributes: null,
            subject: null);

        await outbox.StoreCloudEventAsync(ce, tx);

        await outbox.Received(1).StoreAsync(
            data,
            tx,
            Arg.Is<OutboxMessageMetadata>(m => m.CompanyId == null && m.GetValue("ce-id") == ce.Id),
            null,
            CancellationToken.None);
    }

    [Fact]
    public async Task ToCloudEvent_AndEventPublisher_AllGuardFallbackSchemaAndExtensionBranches_BehaveAsContracted()
    {
        Action nullMsg = () => ((OutboxMessage)null!).ToCloudEvent();
        nullMsg.Should().Throw<ArgumentNullException>().WithParameterName("message")
            .Which.StackTrace.Should().NotContain("ToCloudEventEnvelope");

        Action nullBinMsg = () => ((OutboxMessage)null!).ToBinaryCloudEvent();
        nullBinMsg.Should().Throw<ArgumentNullException>().WithParameterName("message")
            .Which.StackTrace.Should().NotContain("ToCloudEventEnvelope");

        var nonJsonMsg = new OutboxMessage(
            Id: Guid.Parse("11111111-2222-3333-4444-555555555555"),
            MessageType: "Raw.Binary.V1",
            Payload: new byte[] { 0xFF, 0x00, 0xFE },
            CorrelationId: null,
            CausationId: null,
            Headers: ReadOnlyMemory<byte>.Empty,
            CreatedAt: DateTimeOffset.UtcNow,
            ProcessedAt: null,
            DeliverAt: null,
            Status: OutboxMessageStatus.Pending,
            RetryCount: 0,
            Error: null);
        Action badJsonAct = () => nonJsonMsg.ToCloudEvent();
        badJsonAct.Should().Throw<InvalidOperationException>()
            .Which.Message.Should().Contain("11111111-2222-3333-4444-555555555555")
            .And.Contain("does not contain a valid JSON payload; use ToBinaryCloudEvent()");

        var invalidSourceHeaderJson = new OutboxMessage(
            Id: Guid.NewGuid(),
            MessageType: "Orders.Created.V2",
            Payload: "{\"ok\":true}"u8.ToArray(),
            CorrelationId: null,
            CausationId: null,
            Headers: "{\"ce-source\":\"http://[::1:bad\",\"ce-dataschema\":\"https://schemas.example.com/from-hdr\",\"extstr\":\"hello\"}"u8.ToArray(),
            CreatedAt: DateTimeOffset.UtcNow,
            ProcessedAt: null,
            DeliverAt: null,
            Status: OutboxMessageStatus.Pending,
            RetryCount: 0,
            Error: null)
        {
            CompanyId = "comp-77"
        };

        var ceUrnFallback = invalidSourceHeaderJson.ToCloudEvent(defaultSource: null, dataSchema: null);
        ceUrnFallback.Source.Should().Be(new Uri("urn:outbox:orders.created.v2"));
        ceUrnFallback.DataSchema.Should().Be(new Uri("https://schemas.example.com/from-hdr"));
        ceUrnFallback.DataContentType.Should().Be("application/json");
        ceUrnFallback.ExtensionAttributes!["extstr"].Should().BeOfType<string>().Which.Should().Be("hello");
        ceUrnFallback.ExtensionAttributes["companyid"].Should().Be("comp-77");

        var ceDefaultSourceAndExplicitSchema = invalidSourceHeaderJson.ToCloudEvent(
            defaultSource: new Uri("https://fallback.example.com/src"),
            dataSchema: new Uri("https://schemas.example.com/explicit"));
        ceDefaultSourceAndExplicitSchema.Source.Should().Be(new Uri("https://fallback.example.com/src"));
        ceDefaultSourceAndExplicitSchema.DataSchema.Should().Be(new Uri("https://schemas.example.com/explicit"));

        var blankSchemaCompanyOnly = new OutboxMessage(
            Id: Guid.NewGuid(),
            MessageType: "orders.v1",
            Payload: "{\"ok\":1}"u8.ToArray(),
            CorrelationId: null,
            CausationId: null,
            Headers: "{\"ce-dataschema\":\"   \"}"u8.ToArray(),
            CreatedAt: DateTimeOffset.UtcNow,
            ProcessedAt: null,
            DeliverAt: null,
            Status: OutboxMessageStatus.Pending,
            RetryCount: 0,
            Error: null)
        {
            CompanyId = "only-company"
        };
        var ceBlankSchema = blankSchemaCompanyOnly.ToCloudEvent();
        ceBlankSchema.DataSchema.Should().BeNull();
        ceBlankSchema.DataContentType.Should().Be("application/json");
        ceBlankSchema.ExtensionAttributes.Should().ContainSingle()
            .Which.Should().Be(new KeyValuePair<string, object?>("companyid", "only-company"));

        var noExtNoComp = blankSchemaCompanyOnly with { CompanyId = null, Headers = "{}"u8.ToArray() };
        noExtNoComp.ToCloudEvent().ExtensionAttributes.Should().BeNull();

        var explicitTime = new DateTimeOffset(2025, 4, 5, 6, 7, 8, TimeSpan.Zero);
        var ceFixedTime = new CloudEvent<CloudOrderEvent>(
            id: Guid.NewGuid().ToString(),
            source: new Uri("https://orders.example.com"),
            type: "orders.cloud.v1",
            data: new CloudOrderEvent("ORD-TIME", 1m),
            time: explicitTime);
        ceFixedTime.ToOutboxMessage(TestCloudOrderJsonContext.Default.CloudOrderEvent).CreatedAt.Should().Be(explicitTime);

        // OutboxEventPublisher filters out custom headers with blank key or duplicate x-event-id
        var outbox = Substitute.For<IOutbox>();
        var txProvider = Substitute.For<IOutboxTransactionProvider>();
        var tx = Substitute.For<IOutboxTransactionContext>();
        txProvider.CurrentTransaction.Returns(tx);
        var pub = new OutboxEventPublisher(outbox, txProvider);
        var evtId = EventId.New();
        var metaWithProtected = new EventMetadataBuilder()
            .WithHeader("x-event-id", "attempted-override")
            .WithHeader("X-EVENT-ID", "attempted-override-2")
            .WithHeader("x-valid-header", "kept")
            .Build();
        var envEvt = new EnvelopeOrderEvent(evtId, EventType.From("orders.v1"), EventVersion.V1, DateTimeOffset.UtcNow, metaWithProtected);
        await pub.PublishAsync(envEvt);
        await outbox.Received(1).StoreAsync(
            envEvt,
            tx,
            Arg.Is<OutboxMessageMetadata>(m =>
                m.GetValue("x-event-id") == evtId.ToString() &&
                m.GetValue("x-valid-header") == "kept" &&
                m.Entries.Length == 2),
            null,
            CancellationToken.None);
    }
}
