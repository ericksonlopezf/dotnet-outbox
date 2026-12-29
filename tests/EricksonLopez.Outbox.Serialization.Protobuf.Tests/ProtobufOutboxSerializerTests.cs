// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Reflection;
using AwesomeAssertions;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.Serialization;
using EricksonLopez.Outbox.Serialization.Protobuf;
using Microsoft.Extensions.DependencyInjection;
using ProtoBuf;
using Xunit;

namespace EricksonLopez.Outbox.Serialization.Protobuf.Tests;

public class ProtobufOutboxSerializerTests
{
    [ProtoContract]
    public class TestProtoMessage
    {
        [ProtoMember(1)]
        public int Id { get; set; }

        [ProtoMember(2)]
        public string Name { get; set; } = string.Empty;
    }

    private sealed class TrackingBufferWriter : IBufferWriter<byte>
    {
        private readonly ArrayBufferWriter<byte> _inner = new();

        public int GetSpanCallCount { get; private set; }

        public int AdvanceCallCount { get; private set; }

        public ReadOnlySpan<byte> WrittenSpan => _inner.WrittenSpan;

        public void Advance(int count)
        {
            AdvanceCallCount++;
            _inner.Advance(count);
        }

        public Memory<byte> GetMemory(int sizeHint = 0)
        {
            GetSpanCallCount++;
            return _inner.GetMemory(sizeHint);
        }

        public Span<byte> GetSpan(int sizeHint = 0)
        {
            GetSpanCallCount++;
            return _inner.GetSpan(sizeHint);
        }
    }

    [Fact]
    public void Serialize_NullMessage_ThrowsArgumentNullException()
    {
        var serializer = new ProtobufOutboxSerializer();
        var act = () => serializer.Serialize<TestProtoMessage>(null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("message");
    }

    [Fact]
    public void Serialize_WithBufferWriter_NullArguments_ThrowsArgumentNullException()
    {
        var serializer = new ProtobufOutboxSerializer();
        var writer = new ArrayBufferWriter<byte>();
        var msg = new TestProtoMessage { Id = 1, Name = "Test" };

        var act1 = () => serializer.Serialize<TestProtoMessage>(null!, writer);
        act1.Should().Throw<ArgumentNullException>().WithParameterName("message");

        var act2 = () => serializer.Serialize(msg, null!);
        act2.Should().Throw<ArgumentNullException>().WithParameterName("buffer");
    }

    [Fact]
    public void Deserialize_EmptyData_ThrowsArgumentException()
    {
        var serializer = new ProtobufOutboxSerializer();
        var act = () => serializer.Deserialize<TestProtoMessage>(ReadOnlySpan<byte>.Empty);
        act.Should().Throw<ArgumentException>()
            .WithMessage("*Data to deserialize cannot be empty*")
            .WithParameterName("data");
    }

    [Fact]
    public void Serialize_And_Deserialize_RoundTripSucceeds()
    {
        var serializer = new ProtobufOutboxSerializer();
        var original = new TestProtoMessage { Id = 42, Name = "Protocol Buffers" };

        var bytes = serializer.Serialize(original);
        bytes.Length.Should().BeGreaterThan(0);

        var deserialized = serializer.Deserialize<TestProtoMessage>(bytes.Span);

        deserialized.Should().NotBeNull();
        deserialized.Id.Should().Be(42);
        deserialized.Name.Should().Be("Protocol Buffers");
    }

    [Fact]
    public void Serialize_WithBufferWriter_Succeeds()
    {
        var serializer = new ProtobufOutboxSerializer();
        var original = new TestProtoMessage { Id = 99, Name = "BufferWriter" };

        var writer = new ArrayBufferWriter<byte>();
        serializer.Serialize(original, writer);

        var array = writer.WrittenMemory.ToArray();
        array.Length.Should().BeGreaterThan(0);

        var deserialized = serializer.Deserialize<TestProtoMessage>(array);
        deserialized.Id.Should().Be(99);
        deserialized.Name.Should().Be("BufferWriter");
    }

    [Fact]
    public void Serialize_ToBufferWriter_And_Deserialize_FromSlicedSpan_WriteDirectlyAndRoundTrip()
    {
        var serializer = new ProtobufOutboxSerializer();
        var largeName = new string('X', 8192);
        var original = new TestProtoMessage { Id = 777, Name = largeName };

        var trackingWriter = new TrackingBufferWriter();
        serializer.Serialize(original, trackingWriter);

        trackingWriter.GetSpanCallCount.Should().BeGreaterThan(0);
        trackingWriter.AdvanceCallCount.Should().BeGreaterThan(0);

        // Slice inside a larger padded buffer to verify span bounds fidelity
        var padded = new byte[trackingWriter.WrittenSpan.Length + 32];
        Array.Fill(padded, (byte)0xFF);
        trackingWriter.WrittenSpan.CopyTo(padded.AsSpan(16, trackingWriter.WrittenSpan.Length));

        var slice = new ReadOnlySpan<byte>(padded, 16, trackingWriter.WrittenSpan.Length);
        var deserialized = serializer.Deserialize<TestProtoMessage>(slice);

        deserialized.Id.Should().Be(777);
        deserialized.Name.Should().Be(largeName);
    }

    [Fact]
    public void ProtobufOutboxSerializer_ShouldNotHaveDeceptiveUnconditionalSuppressMessageAttributes()
    {
        var type = typeof(ProtobufOutboxSerializer);
        type.GetCustomAttributes<UnconditionalSuppressMessageAttribute>().Should().BeEmpty();

        foreach (var method in type.GetMethods(BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly))
        {
            method.GetCustomAttributes<UnconditionalSuppressMessageAttribute>().Should().BeEmpty();
        }
    }

    [Fact]
    public void UseProtobufSerializer_NullOptions_ThrowsArgumentNullException()
    {
        Action act = () => ProtobufOutboxSerializationExtensions.UseProtobufSerializer(null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("options");
    }

    [Fact]
    public void UseProtobufSerializer_RegistersSerializerInOptions()
    {
        var services = new ServiceCollection();
        services.AddOutbox(opt => opt.UseProtobufSerializer());

        var sp = services.BuildServiceProvider();
        var serializer = sp.GetService<IOutboxSerializer>();

        serializer.Should().NotBeNull();
        serializer.Should().BeOfType<ProtobufOutboxSerializer>();
    }
}
