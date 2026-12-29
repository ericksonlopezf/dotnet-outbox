// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
using System.Reflection;
using AwesomeAssertions;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.Serialization;
using EricksonLopez.Outbox.Serialization.MessagePack;
using MessagePack;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace EricksonLopez.Outbox.Serialization.MessagePack.Tests;

public class MessagePackOutboxSerializerTests
{
    [MessagePackObject]
    public class TestMessagePackMessage
    {
        [Key(0)]
        public int Id { get; set; }

        [Key(1)]
        public string Name { get; set; } = string.Empty;
    }

    [Fact]
    public void Constructor_CustomOptions_And_DefaultOptions_Work()
    {
        var customOptions = MessagePackSerializerOptions.Standard.WithCompression(MessagePackCompression.Lz4Block);
        var serializerCustom = new MessagePackOutboxSerializer(customOptions);

        var optionsField = typeof(MessagePackOutboxSerializer).GetField("_options", BindingFlags.NonPublic | BindingFlags.Instance);
        var actualOptions = optionsField?.GetValue(serializerCustom);
        actualOptions.Should().BeSameAs(customOptions);

        var serializerDefault = new MessagePackOutboxSerializer();
        var defaultOptions = optionsField!.GetValue(serializerDefault).Should().BeOfType<MessagePackSerializerOptions>().Subject;
        defaultOptions.Security.Should().Be(MessagePackSecurity.UntrustedData);
    }

    [Fact]
    public void Constructor_DefaultOptions_EnforcesUntrustedDataSecurity()
    {
        var serializer = new MessagePackOutboxSerializer();
        var optionsField = typeof(MessagePackOutboxSerializer).GetField("_options", BindingFlags.NonPublic | BindingFlags.Instance);
        var defaultOptions = optionsField!.GetValue(serializer).Should().BeOfType<MessagePackSerializerOptions>().Subject;

        defaultOptions.Security.Should().Be(MessagePackSecurity.UntrustedData);
        defaultOptions.Security.MaximumObjectGraphDepth.Should().Be(MessagePackSecurity.UntrustedData.MaximumObjectGraphDepth);
    }

    [Fact]
    public void Serialize_NullMessage_ThrowsArgumentNullException()
    {
        var serializer = new MessagePackOutboxSerializer();
        var act = () => serializer.Serialize<TestMessagePackMessage>(null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("message");
    }

    [Fact]
    public void Serialize_WithBufferWriter_NullArguments_ThrowsArgumentNullException()
    {
        var serializer = new MessagePackOutboxSerializer();
        var writer = new ArrayBufferWriter<byte>();
        var msg = new TestMessagePackMessage { Id = 1, Name = "Test" };

        var act1 = () => serializer.Serialize<TestMessagePackMessage>(null!, writer);
        act1.Should().Throw<ArgumentNullException>().WithParameterName("message");

        var act2 = () => serializer.Serialize(msg, null!);
        act2.Should().Throw<ArgumentNullException>().WithParameterName("buffer");
    }

    [Fact]
    public void Deserialize_EmptyData_ThrowsArgumentException()
    {
        var serializer = new MessagePackOutboxSerializer();
        var act = () => serializer.Deserialize<TestMessagePackMessage>(ReadOnlySpan<byte>.Empty);
        act.Should().Throw<ArgumentException>()
            .WithMessage("*Data to deserialize cannot be empty*")
            .WithParameterName("data");
    }

    [Fact]
    public void Serialize_And_Deserialize_RoundTripSucceeds()
    {
        var serializer = new MessagePackOutboxSerializer();
        var original = new TestMessagePackMessage { Id = 100, Name = "MessagePack Binary" };

        var bytes = serializer.Serialize(original);
        bytes.Length.Should().BeGreaterThan(0);

        var deserialized = serializer.Deserialize<TestMessagePackMessage>(bytes.Span);

        deserialized.Should().NotBeNull();
        deserialized.Id.Should().Be(100);
        deserialized.Name.Should().Be("MessagePack Binary");
    }

    [Fact]
    public void Serialize_WithBufferWriter_Succeeds()
    {
        var serializer = new MessagePackOutboxSerializer();
        var original = new TestMessagePackMessage { Id = 200, Name = "BufferWriter" };

        var writer = new ArrayBufferWriter<byte>();
        serializer.Serialize(original, writer);

        var array = writer.WrittenMemory.ToArray();
        array.Length.Should().BeGreaterThan(0);

        var deserialized = serializer.Deserialize<TestMessagePackMessage>(array);
        deserialized.Id.Should().Be(200);
        deserialized.Name.Should().Be("BufferWriter");
    }

    [Fact]
    public void Deserialize_FromSpan_UsesPooledMemoryWithExactLengthBounds()
    {
        var serializer = new MessagePackOutboxSerializer();
        var original = new TestMessagePackMessage { Id = 303, Name = "PooledSlice" };
        var encoded = serializer.Serialize(original);

        // Pre-poison shared ArrayPool bucket so any unsliced trailing bytes would be non-zero garbage
        var poisoned = ArrayPool<byte>.Shared.Rent(encoded.Length + 64);
        Array.Fill(poisoned, (byte)0xCC);
        ArrayPool<byte>.Shared.Return(poisoned);

        var padded = new byte[encoded.Length + 20];
        Array.Fill(padded, (byte)0xAA);
        encoded.Span.CopyTo(padded.AsSpan(10, encoded.Length));

        var result = serializer.Deserialize<TestMessagePackMessage>(padded.AsSpan(10, encoded.Length));
        result.Id.Should().Be(303);
        result.Name.Should().Be("PooledSlice");
    }

    [Fact]
    public void Deserialize_FromSpan_ReturnsRentedBufferToSharedArrayPool()
    {
        var serializer = new MessagePackOutboxSerializer();
        var payload = serializer.Serialize(new TestMessagePackMessage { Id = 404, Name = new string('A', 90) });

        var probe = ArrayPool<byte>.Shared.Rent(128);
        ArrayPool<byte>.Shared.Return(probe);

        var deserialized = serializer.Deserialize<TestMessagePackMessage>(payload.Span);
        deserialized.Id.Should().Be(404);

        var after = ArrayPool<byte>.Shared.Rent(128);
        try
        {
            ReferenceEquals(after, probe).Should().BeTrue();
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(after);
        }
    }

    [Fact]
    public void UseMessagePackSerializer_NullOptions_ThrowsArgumentNullException()
    {
        Action act = () => MessagePackOutboxSerializationExtensions.UseMessagePackSerializer(null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("options");
    }

    [Fact]
    public void UseMessagePackSerializer_RegistersSerializerInOptions()
    {
        var services = new ServiceCollection();
        services.AddOutbox(opt => opt.UseMessagePackSerializer(MessagePackSerializerOptions.Standard));

        var sp = services.BuildServiceProvider();
        var serializer = sp.GetService<IOutboxSerializer>();

        serializer.Should().NotBeNull();
        serializer.Should().BeOfType<MessagePackOutboxSerializer>();
    }
}
