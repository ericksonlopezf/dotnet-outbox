// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
using System.Text;
using System.Text.Json;
using AwesomeAssertions;
using EricksonLopez.Outbox.Serialization;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Serialization;

[Trait("Category", "Unit")]
public sealed class OutboxCloudEventTests
{
    private static OutboxMessage CreateSampleMessage(
        ReadOnlyMemory<byte>? payload = null,
        ReadOnlyMemory<byte>? headers = null,
        string? correlationId = "corr-123",
        string? causationId = "caus-456",
        string? tenantId = "tenant-01",
        string? companyId = "company-02")
    {
        return new OutboxMessage(
            Id: Guid.Parse("019378a0-0000-7000-8000-000000000001"),
            MessageType: "orders.created.v1",
            Payload: payload ?? "{\"orderId\":\"ORD-42\",\"amount\":150.50}"u8.ToArray(),
            CorrelationId: correlationId,
            CausationId: causationId,
            Headers: headers ?? "{\"ce-source\":\"https://orders.example.com\",\"x-custom-tag\":\"vip\"}"u8.ToArray(),
            CreatedAt: new DateTimeOffset(2026, 12, 15, 10, 30, 0, TimeSpan.Zero),
            ProcessedAt: null,
            DeliverAt: null,
            Status: OutboxMessageStatus.Pending,
            RetryCount: 0,
            Error: null)
        {
            TenantId = tenantId,
            CompanyId = companyId
        };
    }

    [Fact]
    public void ToCloudEventEnvelope_NullMessage_ThrowsArgumentNullException()
    {
        OutboxMessage message = null!;
        var act = () => message.ToCloudEventEnvelope();
        act.Should().Throw<ArgumentNullException>().WithParameterName("message");
    }

    [Fact]
    public void ToCloudEventEnvelope_EmptyMessageType_ThrowsArgumentException()
    {
        var message = CreateSampleMessage() with { MessageType = " " };
        var act = () => message.ToCloudEventEnvelope();
        act.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void ToCloudEventEnvelope_JsonPayload_PopulatesSpecAttributesAndExtensions()
    {
        var message = CreateSampleMessage();

        var envelope = message.ToCloudEventEnvelope(
            subject: "order/ORD-42",
            dataSchema: "https://schemas.example.com/orders.created.v1.json");

        envelope.SpecVersion.Should().Be("1.0");
        envelope.Id.Should().Be("019378a0-0000-7000-8000-000000000001");
        envelope.Source.Should().Be("https://orders.example.com");
        envelope.Type.Should().Be("orders.created.v1");
        envelope.Subject.Should().Be("order/ORD-42");
        envelope.DataContentType.Should().Be("application/json");
        envelope.DataSchema.Should().Be("https://schemas.example.com/orders.created.v1.json");
        envelope.Time.Should().Be(new DateTimeOffset(2026, 12, 15, 10, 30, 0, TimeSpan.Zero));
        envelope.CorrelationId.Should().Be("corr-123");
        envelope.CausationId.Should().Be("caus-456");
        envelope.TenantId.Should().Be("tenant-01");
        envelope.CompanyId.Should().Be("company-02");
        envelope.Data.Should().NotBeNull();
        envelope.Data!.Value.GetProperty("orderId").GetString().Should().Be("ORD-42");
        envelope.DataBase64.Should().BeNull();
        envelope.ExtensionAttributes.Should().ContainKey("xcustomtag");
        envelope.ExtensionAttributes!["xcustomtag"].GetString().Should().Be("vip");
    }

    [Fact]
    public void ToCloudEventEnvelope_WithoutExplicitOrHeaderSource_FallsBackToUrnOutbox()
    {
        var message = CreateSampleMessage(headers: ReadOnlyMemory<byte>.Empty);

        var envelope = message.ToCloudEventEnvelope();

        envelope.Source.Should().Be("urn:outbox:orders.created.v1");
    }

    [Fact]
    public void ToCloudEventEnvelope_BinaryPayload_UsesDataBase64AndOctetStream()
    {
        byte[] binary = [0x01, 0x02, 0xFE, 0xFF];
        var message = CreateSampleMessage(payload: binary);

        var envelope = message.ToCloudEventEnvelope();

        envelope.Data.Should().BeNull();
        envelope.DataBase64.Should().Equal(binary);
        envelope.DataContentType.Should().Be("application/octet-stream");
    }

    [Fact]
    public void ToCloudEventJsonBytes_AndDeserializeCloudEventEnvelope_RoundTripsViaSourceGeneratedContext()
    {
        var message = CreateSampleMessage();

        var jsonBytes = message.ToCloudEventJsonBytes(source: "urn:svc:billing");
        var jsonText = Encoding.UTF8.GetString(jsonBytes);
        jsonText.Should().Contain("\"specversion\":\"1.0\"");
        jsonText.Should().Contain("\"source\":\"urn:svc:billing\"");
        jsonText.Should().Contain("\"type\":\"orders.created.v1\"");

        var deserialized = OutboxCloudEventExtensions.DeserializeCloudEventEnvelope(jsonBytes);
        deserialized.Id.Should().Be(message.Id.ToString("D"));
        deserialized.Source.Should().Be("urn:svc:billing");
        deserialized.Type.Should().Be("orders.created.v1");
        deserialized.CorrelationId.Should().Be("corr-123");
        deserialized.TenantId.Should().Be("tenant-01");
        deserialized.CompanyId.Should().Be("company-02");

        var reconstructed = deserialized.ToOutboxMessage();
        reconstructed.Id.Should().Be(message.Id);
        reconstructed.MessageType.Should().Be("orders.created.v1");
        reconstructed.CorrelationId.Should().Be("corr-123");
        reconstructed.CausationId.Should().Be("caus-456");
        reconstructed.TenantId.Should().Be("tenant-01");
        reconstructed.CompanyId.Should().Be("company-02");
        Encoding.UTF8.GetString(reconstructed.Payload.Span).Should().Contain("ORD-42");
    }

    [Fact]
    public void WriteCloudEventJson_BufferWriter_WritesValidCloudEventsJson()
    {
        var message = CreateSampleMessage();
        var buffer = new ArrayBufferWriter<byte>(256);

        message.WriteCloudEventJson(buffer, source: "urn:test:writer");

        var envelope = OutboxCloudEventExtensions.DeserializeCloudEventEnvelope(buffer.WrittenSpan);
        envelope.Source.Should().Be("urn:test:writer");
        envelope.Type.Should().Be("orders.created.v1");
    }

    [Fact]
    public void OutboxCloudEventEnvelope_UnsupportedSpecVersion_ThrowsJsonException()
    {
        var json = """{"specversion":"0.3","id":"1","source":"urn:s","type":"t"}""";
        var act = () => OutboxCloudEventExtensions.DeserializeCloudEventEnvelope(Encoding.UTF8.GetBytes(json));
        act.Should().Throw<JsonException>();
    }

    [Fact]
    public void CloudEventExtensions_EdgeCasesPrecedenceNormalizationBinaryRoundtripAndNullGuards_Covered()
    {
        // ArgumentNullException guards
        Action nullBuffer = () => CreateSampleMessage().WriteCloudEventJson(null!);
        nullBuffer.Should().Throw<ArgumentNullException>().WithParameterName("buffer");

        Action nullJsonDeser = () => OutboxCloudEventExtensions.DeserializeCloudEventEnvelope("null"u8);
        nullJsonDeser.Should().Throw<InvalidOperationException>().WithMessage("*null*");

        Action nullEnv = () => ((OutboxCloudEventEnvelope)null!).ToOutboxMessage();
        nullEnv.Should().Throw<ArgumentNullException>().WithParameterName("envelope");

        // Header normalization, reserved CloudEvent attribute filtering, length cap (=20 allowed, 21 rejected), uppercase folding, separator stripping
        var richHeaders = Encoding.UTF8.GetBytes("""
            {
              "specversion":"x","id":"x","source":"x","type":"x","datacontenttype":"x","dataschema":"x","subject":"x","time":"x","data":"x","data_base64":"x","correlationid":"x","causationid":"x","tenantid":"x","companyid":"x",
              "ce-source":"https://hdr-source",
              "ce-subject":"hdr-subject",
              "ce-dataschema":"https://hdr-schema",
              "ce-My_Ext.Name-1":"ok-lower-ce",
              "ce-X":"single-char",
              "ce-":"empty-after-ce",
              "   ":"blank-key",
              "bad!key":"invalid-char",
              "---":"only-seps",
              "abcdefghijklmnopqrst":"exact20",
              "abcdefghijklmnopqrstu":"toolong21",
              "dup-key":"first",
              "dup_key":"second"
            }
            """);

        var msgWithHeaders = CreateSampleMessage(payload: ReadOnlyMemory<byte>.Empty, headers: richHeaders);
        var env1 = msgWithHeaders.ToCloudEventEnvelope(dataContentType: null);
        env1.DataContentType.Should().Be("application/json");
        env1.Source.Should().Be("https://hdr-source");
        env1.Subject.Should().Be("hdr-subject");
        env1.DataSchema.Should().Be("https://hdr-schema");
        env1.Data.Should().BeNull();
        env1.DataBase64.Should().BeNull();
        env1.ExtensionAttributes.Should().NotBeNull();
        env1.ExtensionAttributes!.Keys.Should().BeEquivalentTo(["database64", "myextname1", "x", "abcdefghijklmnopqrst", "dupkey"]);
        env1.ExtensionAttributes["dupkey"].GetString().Should().Be("first");

        // Explicit params override header fallbacks; x-source used if ce-source absent; whitespace contentType uses JSON; non-JSON contentType keeps DataBase64 + custom contentType
        var xSourceHeaders = Encoding.UTF8.GetBytes("""{"x-source":"urn:x-source","ce-subject":"hdr-subj"}""");
        var env2 = CreateSampleMessage(payload: "{\"a\":1}"u8.ToArray(), headers: xSourceHeaders)
            .ToCloudEventEnvelope(source: "urn:explicit", dataContentType: "   ", subject: "explicit-subj", dataSchema: "https://explicit-schema");
        env2.Source.Should().Be("urn:explicit");
        env2.Subject.Should().Be("explicit-subj");
        env2.DataSchema.Should().Be("https://explicit-schema");
        env2.Data!.Value.GetProperty("a").GetInt32().Should().Be(1);

        var envXSource = CreateSampleMessage(payload: "plain"u8.ToArray(), headers: xSourceHeaders)
            .ToCloudEventEnvelope(dataContentType: "text/plain");
        envXSource.Source.Should().Be("urn:x-source");
        envXSource.DataContentType.Should().Be("text/plain");
        envXSource.Data.Should().BeNull();
        envXSource.DataBase64.Should().Equal("plain"u8.ToArray());

        // Header-only empty JSON "{}" returns null extension attributes; ToOutboxMessage handles non-Guid Id, Time=null, DataBase64, Data=null, and mixed ExtensionAttributes
        var envNoTime = new OutboxCloudEventEnvelope
        {
            Id = "non-guid-ce-id",
            Source = "urn:src",
            Type = "evt.type",
            Subject = "my-subj",
            DataSchema = "https://schema",
            Time = null,
            Data = null,
            DataBase64 = new byte[] { 9, 8, 7 },
            ExtensionAttributes = new System.Collections.Generic.Dictionary<string, JsonElement>
            {
                ["extstr"] = JsonDocument.Parse("\"hello\"").RootElement.Clone(),
                ["extnum"] = JsonDocument.Parse("42").RootElement.Clone(),
                ["extnull"] = JsonDocument.Parse("null").RootElement.Clone()
            }
        };
        var reconstructedBinary = envNoTime.ToOutboxMessage();
        reconstructedBinary.CreatedAt.Should().BeCloseTo(DateTimeOffset.UtcNow, TimeSpan.FromSeconds(5));
        reconstructedBinary.Payload.ToArray().Should().Equal(9, 8, 7);
        var hdrJson = Encoding.UTF8.GetString(reconstructedBinary.Headers.Span);
        hdrJson.Should().Contain("\"ce-source\":\"urn:src\"");
        hdrJson.Should().Contain("\"ce-subject\":\"my-subj\"");
        hdrJson.Should().Contain("\"ce-dataschema\":\"https://schema\"");
        hdrJson.Should().Contain("\"originalceid\":\"non-guid-ce-id\"");
        hdrJson.Should().Contain("\"extstr\":\"hello\"");
        hdrJson.Should().Contain("\"extnum\":\"42\"");
        hdrJson.Should().NotContain("extnull");

        var envEmptyPayload = new OutboxCloudEventEnvelope
        {
            Id = Guid.NewGuid().ToString("D"),
            Source = "urn:src",
            Type = "evt.empty",
            Subject = "   ",
            DataSchema = "  ",
            Time = DateTimeOffset.UtcNow
        };
        var reconstructedEmpty = envEmptyPayload.ToOutboxMessage();
        reconstructedEmpty.Payload.IsEmpty.Should().BeTrue();
        var emptyHdrJson = Encoding.UTF8.GetString(reconstructedEmpty.Headers.Span);
        emptyHdrJson.Should().NotContain("ce-subject");
        emptyHdrJson.Should().NotContain("ce-dataschema");
        emptyHdrJson.Should().NotContain("originalceid");
    }
}
