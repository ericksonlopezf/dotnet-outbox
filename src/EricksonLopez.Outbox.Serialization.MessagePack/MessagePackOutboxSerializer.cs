// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
using EricksonLopez.Outbox.Serialization;
using MessagePack;

namespace EricksonLopez.Outbox.Serialization.MessagePack;

/// <summary>
/// Provides a high-performance, compact binary serializer implementation using MessagePack.
/// </summary>
public sealed class MessagePackOutboxSerializer : IOutboxSerializer
{
    private static readonly MessagePackSerializerOptions DefaultOptions =
        MessagePackSerializerOptions.Standard.WithSecurity(MessagePackSecurity.UntrustedData);

    private readonly MessagePackSerializerOptions _options;

    /// <summary>
    /// Initializes a new instance of the <see cref="MessagePackOutboxSerializer"/> class.
    /// </summary>
    /// <param name="options">
    /// Optional MessagePack serializer options (defaults to <see cref="MessagePackSerializerOptions.Standard"/>
    /// hardened with <see cref="MessagePackSecurity.UntrustedData"/>).
    /// </param>
    public MessagePackOutboxSerializer(MessagePackSerializerOptions? options = null)
    {
        _options = options ?? DefaultOptions;
    }

    /// <inheritdoc/>
    public ReadOnlyMemory<byte> Serialize<TMessage>(TMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);

        return MessagePackSerializer.Serialize(message, _options);
    }

    /// <inheritdoc/>
    public void Serialize<TMessage>(TMessage message, IBufferWriter<byte> buffer)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(buffer);

        MessagePackSerializer.Serialize(buffer, message, _options);
    }

    /// <inheritdoc/>
    public TMessage Deserialize<TMessage>(ReadOnlySpan<byte> data)
    {
        if (data.Length == 0)
        {
            throw new ArgumentException("Data to deserialize cannot be empty.", nameof(data));
        }

        var rented = ArrayPool<byte>.Shared.Rent(data.Length);
        try
        {
            data.CopyTo(rented);
            return MessagePackSerializer.Deserialize<TMessage>(new ReadOnlyMemory<byte>(rented, 0, data.Length), _options);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }
}
