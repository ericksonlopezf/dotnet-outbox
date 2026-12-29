// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
using System.Text;
using System.Text.Json;
using AwesomeAssertions;
using EricksonLopez.Outbox.Serialization;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Serialization;

public sealed class DefaultOutboxJsonSerializerEmpiricalTests
{
    private static readonly DateTimeOffset FixedTimestamp = new(2026, 11, 23, 0, 0, 0, TimeSpan.Zero);
    private readonly DefaultOutboxJsonSerializer _sut = new();

    [Fact]
    public void Serialize_StringPayload_ReturnsRawUtf8WithoutDoubleEscaping()
    {
        const string rawJson = """{"eventId":"018f0000-0000-7000-8000-000000000001","status":"Completed"}""";

        var memory = _sut.Serialize(rawJson);
        var outputString = Encoding.UTF8.GetString(memory.Span);

        outputString.Should().Be(rawJson);
        outputString.Should().NotStartWith("\"{\\\"");
    }

    [Fact]
    public void Serialize_BufferWriter_WithStringPayload_WritesRawUtf8()
    {
        const string rawJson = """{"type":"OrderConfirmed","amount":150.00}""";
        var bufferWriter = new ArrayBufferWriter<byte>();

        _sut.Serialize(rawJson, bufferWriter);
        var output = Encoding.UTF8.GetString(bufferWriter.WrittenSpan);

        output.Should().Be(rawJson);
    }

    [Fact]
    public void SerializeAndDeserialize_StronglyTypedObject_RoundTripsAccurately()
    {
        var payload = new TestOutboxPayload(
            EventId: Guid.Parse("018f0000-0000-7000-8000-000000000042"),
            EventName: "OrderCompletedIntegrationEvent",
            Amount: 1250.75m,
            OccurredOnUtc: FixedTimestamp);

        var bytes = _sut.Serialize(payload);
        var deserialized = _sut.Deserialize<TestOutboxPayload>(bytes.Span);

        deserialized.Should().NotBeNull();
        deserialized.EventId.Should().Be(payload.EventId);
        deserialized.EventName.Should().Be(payload.EventName);
        deserialized.Amount.Should().Be(payload.Amount);
        deserialized.OccurredOnUtc.Should().Be(payload.OccurredOnUtc);
    }

    [Fact]
    public void Deserialize_StringPayload_DecodesUtf8String()
    {
        const string expected = """{"sample":"data"}""";
        var bytes = Encoding.UTF8.GetBytes(expected);

        var result = _sut.Deserialize<string>(bytes);

        result.Should().Be(expected);
    }

    [Fact]
    public void Deserialize_MalformedJson_ThrowsJsonException()
    {
        var malformedBytes = Encoding.UTF8.GetBytes("{not valid json");

        var act = () => _sut.Deserialize<TestOutboxPayload>(malformedBytes);

        act.Should().Throw<JsonException>();
    }

    [Fact]
    public void Serialize_PolymorphicBoxedObject_SerializesRuntimeTypeProperties()
    {
        object boxedPayload = new TestOutboxPayload(
            EventId: Guid.Parse("018f0000-0000-7000-8000-000000000099"),
            EventName: "PolymorphicEvent",
            Amount: 99.99m,
            OccurredOnUtc: FixedTimestamp);

        var bytes = _sut.Serialize<object>(boxedPayload);
        var json = Encoding.UTF8.GetString(bytes.Span);

        json.Should().Contain("PolymorphicEvent");
        json.Should().Contain("99.99");
    }
}
