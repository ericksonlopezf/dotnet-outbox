// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
using EricksonLopez.Outbox.Serialization;
using ProtoBuf;

namespace EricksonLopez.Outbox.Serialization.Protobuf;

/// <summary>
/// Provides a high-performance, compact binary serializer implementation using Protocol Buffers (protobuf-net).
/// </summary>
public sealed class ProtobufOutboxSerializer : IOutboxSerializer
{
    /// <inheritdoc/>
    public ReadOnlyMemory<byte> Serialize<TMessage>(TMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);

        var writer = new ArrayBufferWriter<byte>();
        Serializer.Serialize(writer, message);
        return writer.WrittenMemory;
    }

    /// <inheritdoc/>
    public void Serialize<TMessage>(TMessage message, IBufferWriter<byte> buffer)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(buffer);

        Serializer.Serialize(buffer, message);
    }

    /// <inheritdoc/>
    public TMessage Deserialize<TMessage>(ReadOnlySpan<byte> data)
    {
        if (data.Length == 0)
        {
            throw new ArgumentException("Data to deserialize cannot be empty.", nameof(data));
        }

        return Serializer.Deserialize<TMessage>(data);
    }
}
