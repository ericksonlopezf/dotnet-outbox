// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using System.Text.Json;

namespace EricksonLopez.Outbox.Serialization;

/// <summary>
/// Provides a UTF-8 JSON <see cref="IOutboxSerializer"/> with a raw UTF-8 passthrough fast path when the message type is <see cref="string"/>
/// (preventing double-escaped JSON string literals when pre-serialized JSON payloads are enqueued).
/// </summary>
/// <remarks>
/// For strict Native AOT source-generated serialization, prefer <see cref="NativeAotJsonSerializer"/>.
/// </remarks>
[RequiresUnreferencedCode("DefaultOutboxJsonSerializer uses reflection-based JsonSerializer for non-string types; use NativeAotJsonSerializer with JsonSerializerContext in Native AOT deployments.")]
[RequiresDynamicCode("DefaultOutboxJsonSerializer uses reflection-based JsonSerializer for non-string types; use NativeAotJsonSerializer with JsonSerializerContext in Native AOT deployments.")]
public sealed class DefaultOutboxJsonSerializer : IOutboxSerializer
{
    private readonly JsonSerializerOptions? _options;

    /// <summary>
    /// Initializes a new instance of the <see cref="DefaultOutboxJsonSerializer"/> class.
    /// </summary>
    /// <param name="options">Optional <see cref="JsonSerializerOptions"/>.</param>
    public DefaultOutboxJsonSerializer(JsonSerializerOptions? options = null)
    {
        _options = options;
    }

    /// <inheritdoc />
    public ReadOnlyMemory<byte> Serialize<TMessage>(TMessage message)
    {
        if (message is string strPayload)
        {
            return Encoding.UTF8.GetBytes(strPayload);
        }

        return JsonSerializer.SerializeToUtf8Bytes(message, _options);
    }

    /// <inheritdoc />
    public void Serialize<TMessage>(TMessage message, IBufferWriter<byte> buffer)
    {
        ArgumentNullException.ThrowIfNull(buffer);

        if (message is string strPayload)
        {
            var byteCount = Encoding.UTF8.GetByteCount(strPayload);
            var span = buffer.GetSpan(byteCount);
            var written = Encoding.UTF8.GetBytes(strPayload.AsSpan(), span);
            buffer.Advance(written);
            return;
        }

        var jsonBytes = JsonSerializer.SerializeToUtf8Bytes(message, _options);
        var destSpan = buffer.GetSpan(jsonBytes.Length);
        jsonBytes.CopyTo(destSpan);
        buffer.Advance(jsonBytes.Length);
    }

    /// <inheritdoc />
    public TMessage Deserialize<TMessage>(ReadOnlySpan<byte> data)
    {
        if (typeof(TMessage) == typeof(string))
        {
            return (TMessage)(object)Encoding.UTF8.GetString(data);
        }

        return JsonSerializer.Deserialize<TMessage>(data, _options)!;
    }
}
