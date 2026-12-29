// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Text;
using System.Text.Json;
using EricksonLopez.Outbox.Dispatcher;

namespace EricksonLopez.Outbox.Serialization;

/// <summary>
/// Provides Native AOT-safe conversion extensions between <see cref="OutboxMessage"/> and
/// CNCF CloudEvents v1.0 JSON envelopes (<see cref="OutboxCloudEventEnvelope"/>) per ADR-063.
/// </summary>
public static class OutboxCloudEventExtensions
{
    private const int MaxExtensionAttributeNameLength = 20;

    private static readonly FrozenSet<string> ReservedCloudEventAttributes =
        new[]
        {
            "specversion",
            "id",
            "source",
            "type",
            "datacontenttype",
            "dataschema",
            "subject",
            "time",
            "data",
            "data_base64",
            "correlationid",
            "causationid",
            "tenantid",
            "companyid"
        }.ToFrozenSet(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Converts an <see cref="OutboxMessage"/> into a CNCF CloudEvents v1.0 <see cref="OutboxCloudEventEnvelope"/>.
    /// </summary>
    /// <param name="message">The outbox message to wrap.</param>
    /// <param name="source">The optional originating source URI-reference. Defaults to <c>urn:outbox:{message.MessageType}</c> when absent from headers.</param>
    /// <param name="dataContentType">The payload content type (defaults to <c>application/json</c>).</param>
    /// <param name="subject">The optional CloudEvents <c>subject</c> attribute.</param>
    /// <param name="dataSchema">The optional CloudEvents <c>dataschema</c> URI-reference.</param>
    /// <returns>A populated <see cref="OutboxCloudEventEnvelope"/>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="message"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="message"/> has an empty <see cref="OutboxMessage.MessageType"/>.</exception>
    public static OutboxCloudEventEnvelope ToCloudEventEnvelope(
        this OutboxMessage message,
        string? source = null,
        string? dataContentType = "application/json",
        string? subject = null,
        string? dataSchema = null)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentException.ThrowIfNullOrWhiteSpace(message.MessageType);

        var headers = ParseHeaders(message.Headers);
        var resolvedSource = ResolveSource(source, headers, message.MessageType);
        var resolvedSubject = subject ?? GetHeader(headers, "ce-subject");
        var resolvedSchema = dataSchema ?? GetHeader(headers, "ce-dataschema");
        var resolvedContentType = dataContentType ?? "application/json";

        JsonElement? jsonData = null;
        byte[]? binaryData = null;

        if (!message.Payload.IsEmpty)
        {
            if (IsJsonContentType(resolvedContentType) && TryParseJsonElement(message.Payload, out var parsedElement))
            {
                jsonData = parsedElement;
            }
            else
            {
                binaryData = message.Payload.ToArray();
                if (IsJsonContentType(resolvedContentType))
                {
                    resolvedContentType = "application/octet-stream";
                }
            }
        }

        Dictionary<string, JsonElement>? extensionAttributes = null;
        if (headers is { Count: > 0 })
        {
            foreach (var (key, value) in headers)
            {
                if (TryNormalizeExtensionAttributeName(key, out var normalizedKey) &&
                    !ReservedCloudEventAttributes.Contains(normalizedKey) &&
                    !string.Equals(key, "ce-source", StringComparison.OrdinalIgnoreCase) &&
                    !string.Equals(key, "ce-subject", StringComparison.OrdinalIgnoreCase) &&
                    !string.Equals(key, "ce-dataschema", StringComparison.OrdinalIgnoreCase))
                {
                    extensionAttributes ??= new Dictionary<string, JsonElement>(StringComparer.Ordinal);
                    if (!extensionAttributes.ContainsKey(normalizedKey))
                    {
                        extensionAttributes[normalizedKey] = JsonSerializer.SerializeToElement(
                            value,
                            OutboxCloudEventsJsonSerializerContext.Default.String);
                    }
                }
            }
        }

        return new OutboxCloudEventEnvelope
        {
            Id = message.Id.ToString("D"),
            Source = resolvedSource,
            Type = message.MessageType,
            Subject = resolvedSubject,
            Time = message.CreatedAt.ToUniversalTime(),
            DataContentType = resolvedContentType,
            DataSchema = resolvedSchema,
            Data = jsonData,
            DataBase64 = binaryData,
            CorrelationId = message.CorrelationId,
            CausationId = message.CausationId,
            TenantId = message.TenantId,
            CompanyId = message.CompanyId,
            ExtensionAttributes = extensionAttributes
        };
    }

    /// <summary>
    /// Serializes an <see cref="OutboxMessage"/> directly to CloudEvents v1.0 UTF-8 JSON bytes using
    /// the source-generated <see cref="OutboxCloudEventsJsonSerializerContext"/>.
    /// </summary>
    /// <param name="message">The outbox message to serialize.</param>
    /// <param name="source">The optional originating source URI-reference.</param>
    /// <param name="dataContentType">The payload content type (defaults to <c>application/json</c>).</param>
    /// <param name="subject">The optional CloudEvents <c>subject</c> attribute.</param>
    /// <param name="dataSchema">The optional CloudEvents <c>dataschema</c> URI-reference.</param>
    /// <returns>The UTF-8 encoded CloudEvents v1.0 JSON payload.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="message"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="message"/> has an empty <see cref="OutboxMessage.MessageType"/>.</exception>
    public static byte[] ToCloudEventJsonBytes(
        this OutboxMessage message,
        string? source = null,
        string? dataContentType = "application/json",
        string? subject = null,
        string? dataSchema = null)
    {
        var envelope = message.ToCloudEventEnvelope(source, dataContentType, subject, dataSchema);
        return JsonSerializer.SerializeToUtf8Bytes(
            envelope,
            OutboxCloudEventsJsonSerializerContext.Default.OutboxCloudEventEnvelope);
    }

    /// <summary>
    /// Serializes an <see cref="OutboxMessage"/> into the specified <see cref="IBufferWriter{T}"/> as CloudEvents v1.0 JSON
    /// using the source-generated <see cref="OutboxCloudEventsJsonSerializerContext"/>.
    /// </summary>
    /// <param name="message">The outbox message to serialize.</param>
    /// <param name="buffer">The destination buffer writer.</param>
    /// <param name="source">The optional originating source URI-reference.</param>
    /// <param name="dataContentType">The payload content type (defaults to <c>application/json</c>).</param>
    /// <param name="subject">The optional CloudEvents <c>subject</c> attribute.</param>
    /// <param name="dataSchema">The optional CloudEvents <c>dataschema</c> URI-reference.</param>
    /// <exception cref="ArgumentNullException"><paramref name="message"/> or <paramref name="buffer"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="message"/> has an empty <see cref="OutboxMessage.MessageType"/>.</exception>
    public static void WriteCloudEventJson(
        this OutboxMessage message,
        IBufferWriter<byte> buffer,
        string? source = null,
        string? dataContentType = "application/json",
        string? subject = null,
        string? dataSchema = null)
    {
        ArgumentNullException.ThrowIfNull(buffer);
        var envelope = message.ToCloudEventEnvelope(source, dataContentType, subject, dataSchema);
        using var writer = new Utf8JsonWriter(buffer);
        JsonSerializer.Serialize(
            writer,
            envelope,
            OutboxCloudEventsJsonSerializerContext.Default.OutboxCloudEventEnvelope);
        writer.Flush();
    }

    /// <summary>
    /// Deserializes a CloudEvents v1.0 UTF-8 JSON payload into an <see cref="OutboxCloudEventEnvelope"/>
    /// using the source-generated <see cref="OutboxCloudEventsJsonSerializerContext"/>.
    /// </summary>
    /// <param name="utf8Json">The UTF-8 JSON bytes.</param>
    /// <returns>The deserialized <see cref="OutboxCloudEventEnvelope"/>.</returns>
    /// <exception cref="InvalidOperationException">The JSON payload deserialized to <see langword="null"/>.</exception>
    public static OutboxCloudEventEnvelope DeserializeCloudEventEnvelope(ReadOnlySpan<byte> utf8Json)
    {
        return JsonSerializer.Deserialize(
                   utf8Json,
                   OutboxCloudEventsJsonSerializerContext.Default.OutboxCloudEventEnvelope)
               ?? throw new InvalidOperationException("CloudEvent JSON payload deserialized to null.");
    }

    /// <summary>
    /// Converts a <see cref="OutboxCloudEventEnvelope"/> back into an <see cref="OutboxMessage"/>.
    /// </summary>
    /// <param name="envelope">The CloudEvents v1.0 envelope.</param>
    /// <returns>A reconstructed <see cref="OutboxMessage"/>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="envelope"/> is <see langword="null"/>.</exception>
    public static OutboxMessage ToOutboxMessage(this OutboxCloudEventEnvelope envelope)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        var id = Guid.TryParse(envelope.Id, out var parsedId) ? parsedId : Guid.NewGuid();
        var createdAt = envelope.Time ?? DateTimeOffset.UtcNow;

        byte[] payloadBytes;
        if (envelope.Data is { ValueKind: not JsonValueKind.Undefined and not JsonValueKind.Null } dataElement)
        {
            payloadBytes = Encoding.UTF8.GetBytes(dataElement.GetRawText());
        }
        else if (envelope.DataBase64 is not null)
        {
            payloadBytes = envelope.DataBase64;
        }
        else
        {
            payloadBytes = Array.Empty<byte>();
        }

        byte[] headersBytes = BuildHeadersJson(envelope);

        return new OutboxMessage(
            Id: id,
            MessageType: envelope.Type,
            Payload: payloadBytes,
            CorrelationId: envelope.CorrelationId,
            CausationId: envelope.CausationId,
            Headers: headersBytes,
            CreatedAt: createdAt,
            ProcessedAt: null,
            DeliverAt: null,
            Status: OutboxMessageStatus.Pending,
            RetryCount: 0,
            Error: null)
        {
            TenantId = envelope.TenantId,
            CompanyId = envelope.CompanyId
        };
    }

    private static Dictionary<string, string>? ParseHeaders(ReadOnlyMemory<byte> headers)
    {
        if (headers.IsEmpty)
        {
            return null;
        }

        var dict = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        OutboxChannel.ParseHeadersFast(headers.Span, dict);
        return dict.Count > 0 ? dict : null;
    }

    private static string ResolveSource(string? explicitSource, Dictionary<string, string>? headers, string messageType)
    {
        if (!string.IsNullOrWhiteSpace(explicitSource))
        {
            return explicitSource;
        }

        var headerSource = GetHeader(headers, "ce-source") ?? GetHeader(headers, "x-source");
        if (!string.IsNullOrWhiteSpace(headerSource))
        {
            return headerSource;
        }

        return $"urn:outbox:{messageType.ToLowerInvariant()}";
    }

    private static string? GetHeader(Dictionary<string, string>? headers, string key) =>
        headers is not null && headers.TryGetValue(key, out var val) ? val : null;

    private static bool IsJsonContentType(string? contentType) =>
        string.IsNullOrWhiteSpace(contentType) ||
        contentType.Contains("json", StringComparison.OrdinalIgnoreCase);

    private static bool TryParseJsonElement(ReadOnlyMemory<byte> payload, out JsonElement element)
    {
        try
        {
            using var doc = JsonDocument.Parse(payload);
            element = doc.RootElement.Clone();
            return true;
        }
        catch (JsonException)
        {
            element = default;
            return false;
        }
    }

    private static bool TryNormalizeExtensionAttributeName(string key, out string normalized)
    {
        normalized = string.Empty;
        if (string.IsNullOrWhiteSpace(key))
        {
            return false;
        }

        var span = key.AsSpan();
        if (span.StartsWith("ce-", StringComparison.OrdinalIgnoreCase))
        {
            span = span.Slice(3);
        }

        var sb = new StringBuilder(span.Length);
        for (int i = 0; i < span.Length; i++)
        {
            char c = span[i];
            if (c is >= 'a' and <= 'z' or >= '0' and <= '9')
            {
                sb.Append(c);
            }
            else if (c is >= 'A' and <= 'Z')
            {
                sb.Append((char)(c + ('a' - 'A')));
            }
            else if (c is '-' or '_' or '.')
            {
                continue;
            }
            else
            {
                return false;
            }
        }

        if (sb.Length == 0 || sb.Length > MaxExtensionAttributeNameLength)
        {
            return false;
        }

        normalized = sb.ToString();
        return true;
    }

    private static byte[] BuildHeadersJson(OutboxCloudEventEnvelope envelope)
    {
        var buffer = new ArrayBufferWriter<byte>(256);
        using var writer = new Utf8JsonWriter(buffer);
        writer.WriteStartObject();
        writer.WriteString("ce-source", envelope.Source);

        if (!string.IsNullOrWhiteSpace(envelope.Subject))
        {
            writer.WriteString("ce-subject", envelope.Subject);
        }

        if (!string.IsNullOrWhiteSpace(envelope.DataSchema))
        {
            writer.WriteString("ce-dataschema", envelope.DataSchema);
        }

        if (!Guid.TryParse(envelope.Id, out _))
        {
            writer.WriteString("originalceid", envelope.Id);
        }

        if (envelope.ExtensionAttributes is not null)
        {
            foreach (var (key, value) in envelope.ExtensionAttributes)
            {
                if (value.ValueKind == JsonValueKind.String)
                {
                    writer.WriteString(key, value.GetString());
                }
                else if (value.ValueKind is not JsonValueKind.Null and not JsonValueKind.Undefined)
                {
                    writer.WriteString(key, value.GetRawText());
                }
            }
        }

        writer.WriteEndObject();
        writer.Flush();
        return buffer.WrittenSpan.ToArray();
    }
}
