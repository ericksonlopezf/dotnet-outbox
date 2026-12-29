// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Events.CloudEvents;
using EricksonLopez.Events.CloudEvents.Serialization;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Serialization;

namespace EricksonLopez.Outbox.Events;

/// <summary>
/// Provides Native AOT-compatible bridging extensions between <see cref="OutboxMessage"/> / <see cref="IOutbox"/>
/// and <see cref="CloudEvent{TData}"/> from <c>EricksonLopez.Events.CloudEvents</c> (ADR-063).
/// </summary>
public static class OutboxCloudEventBridgeExtensions
{
    /// <summary>
    /// Converts an <see cref="OutboxMessage"/> into a CNCF <see cref="CloudEvent{TData}"/> carrying a <see cref="JsonElement"/> payload.
    /// </summary>
    /// <param name="message">The outbox message to convert.</param>
    /// <param name="defaultSource">The fallback source URI-reference when not present in message headers.</param>
    /// <param name="dataSchema">The optional CloudEvents <c>dataschema</c> URI.</param>
    /// <param name="subject">The optional CloudEvents <c>subject</c> attribute.</param>
    /// <returns>A <see cref="CloudEvent{TData}"/> representing the outbox message.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="message"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="message"/> has an empty or non-JSON payload.</exception>
    public static CloudEvent<JsonElement> ToCloudEvent(
        this OutboxMessage message,
        Uri? defaultSource = null,
        Uri? dataSchema = null,
        string? subject = null)
    {
        ArgumentNullException.ThrowIfNull(message);

        var envelope = message.ToCloudEventEnvelope(
            source: defaultSource?.OriginalString,
            dataContentType: "application/json",
            subject: subject,
            dataSchema: dataSchema?.OriginalString);

        if (envelope.Data is not { } jsonElement)
        {
            throw new InvalidOperationException(
                $"Outbox message '{message.Id}' ({message.MessageType}) does not contain a valid JSON payload; use ToBinaryCloudEvent() for binary payloads.");
        }

        if (!Uri.TryCreate(envelope.Source, UriKind.RelativeOrAbsolute, out var sourceUri))
        {
            sourceUri = defaultSource ?? new Uri($"urn:outbox:{message.MessageType.ToLowerInvariant()}");
        }

        Uri? resolvedSchema = dataSchema;
        if (resolvedSchema is null &&
            !string.IsNullOrWhiteSpace(envelope.DataSchema) &&
            Uri.TryCreate(envelope.DataSchema, UriKind.RelativeOrAbsolute, out var parsedSchema))
        {
            resolvedSchema = parsedSchema;
        }

        Dictionary<string, object?>? extensions = null;
        if (envelope.ExtensionAttributes is { Count: > 0 })
        {
            extensions = new Dictionary<string, object?>(envelope.ExtensionAttributes.Count, StringComparer.Ordinal);
            foreach (var (key, value) in envelope.ExtensionAttributes)
            {
                extensions[key] = value.ValueKind == JsonValueKind.String ? value.GetString() : value;
            }
        }

        if (!string.IsNullOrWhiteSpace(envelope.CompanyId))
        {
            extensions ??= new Dictionary<string, object?>(StringComparer.Ordinal);
            extensions["companyid"] = envelope.CompanyId;
        }

        return new CloudEvent<JsonElement>(
            id: envelope.Id,
            source: sourceUri,
            type: envelope.Type,
            data: jsonElement,
            time: envelope.Time,
            dataContentType: envelope.DataContentType ?? "application/json",
            dataSchema: resolvedSchema,
            correlationId: envelope.CorrelationId,
            causationId: envelope.CausationId,
            tenantId: envelope.TenantId,
            extensionAttributes: extensions,
            subject: envelope.Subject);
    }

    /// <summary>
    /// Converts an <see cref="OutboxMessage"/> carrying a binary or opaque payload into a <see cref="CloudEvent{TData}"/> of <see cref="byte"/> array.
    /// </summary>
    /// <param name="message">The outbox message to convert.</param>
    /// <param name="defaultSource">The fallback source URI-reference.</param>
    /// <param name="dataContentType">The MIME content type (defaults to <c>application/octet-stream</c>).</param>
    /// <param name="dataSchema">The optional CloudEvents <c>dataschema</c> URI.</param>
    /// <param name="subject">The optional CloudEvents <c>subject</c> attribute.</param>
    /// <returns>A <see cref="CloudEvent{TData}"/> with <see cref="CloudEvent{TData}.DataBase64"/> populated.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="message"/> is <see langword="null"/>.</exception>
    public static CloudEvent<byte[]> ToBinaryCloudEvent(
        this OutboxMessage message,
        Uri? defaultSource = null,
        string dataContentType = "application/octet-stream",
        Uri? dataSchema = null,
        string? subject = null)
    {
        ArgumentNullException.ThrowIfNull(message);

        var envelope = message.ToCloudEventEnvelope(
            source: defaultSource?.OriginalString,
            dataContentType: dataContentType,
            subject: subject,
            dataSchema: dataSchema?.OriginalString);

        if (!Uri.TryCreate(envelope.Source, UriKind.RelativeOrAbsolute, out var sourceUri))
        {
            sourceUri = defaultSource ?? new Uri($"urn:outbox:{message.MessageType.ToLowerInvariant()}");
        }

        var payload = message.Payload.ToArray();
        return new CloudEvent<byte[]>(
            id: envelope.Id,
            source: sourceUri,
            type: envelope.Type,
            data: payload,
            time: envelope.Time,
            dataContentType: dataContentType,
            dataSchema: dataSchema,
            correlationId: envelope.CorrelationId,
            causationId: envelope.CausationId,
            tenantId: envelope.TenantId,
            extensionAttributes: null,
            subject: envelope.Subject)
        {
            DataBase64 = payload
        };
    }

    /// <summary>
    /// Serializes an <see cref="OutboxMessage"/> directly using <see cref="CloudEventsJsonSerializerContext.Default"/>.
    /// </summary>
    /// <param name="message">The outbox message to serialize.</param>
    /// <param name="defaultSource">The fallback source URI-reference.</param>
    /// <returns>UTF-8 JSON bytes formatted per CloudEvents v1.0.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="message"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="message"/> has an empty or non-JSON payload.</exception>
    public static byte[] ToCloudEventsContractJsonBytes(
        this OutboxMessage message,
        Uri? defaultSource = null)
    {
        var cloudEvent = message.ToCloudEvent(defaultSource);
        return JsonSerializer.SerializeToUtf8Bytes(
            cloudEvent,
            CloudEventsJsonSerializerContext.Default.CloudEventJsonElement);
    }

    /// <summary>
    /// Converts a <see cref="CloudEvent{TData}"/> carrying <see cref="JsonElement"/> into an <see cref="OutboxMessage"/>.
    /// </summary>
    /// <param name="cloudEvent">The CloudEvent to convert.</param>
    /// <returns>A new <see cref="OutboxMessage"/> ready for persistence.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="cloudEvent"/> is <see langword="null"/>.</exception>
    public static OutboxMessage ToOutboxMessage(this CloudEvent<JsonElement> cloudEvent)
    {
        ArgumentNullException.ThrowIfNull(cloudEvent);
        return ToOutboxMessageCore(
            cloudEvent,
            Encoding.UTF8.GetBytes(cloudEvent.Data.GetRawText()));
    }

    /// <summary>
    /// Converts a strongly-typed <see cref="CloudEvent{TData}"/> into an <see cref="OutboxMessage"/> using a source-generated <see cref="JsonTypeInfo{T}"/>.
    /// </summary>
    /// <typeparam name="TData">The payload type.</typeparam>
    /// <param name="cloudEvent">The CloudEvent to convert.</param>
    /// <param name="dataTypeInfo">The source-generated <see cref="JsonTypeInfo{T}"/> for <typeparamref name="TData"/>.</param>
    /// <returns>A new <see cref="OutboxMessage"/> ready for persistence.</returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="cloudEvent"/> or <paramref name="dataTypeInfo"/> is <see langword="null"/>.
    /// </exception>
    public static OutboxMessage ToOutboxMessage<TData>(
        this CloudEvent<TData> cloudEvent,
        JsonTypeInfo<TData> dataTypeInfo)
    {
        ArgumentNullException.ThrowIfNull(cloudEvent);
        ArgumentNullException.ThrowIfNull(dataTypeInfo);

        var payload = JsonSerializer.SerializeToUtf8Bytes(cloudEvent.Data, dataTypeInfo);
        return ToOutboxMessageCore(cloudEvent, payload);
    }

    /// <summary>
    /// Atomically stores a strongly-typed <see cref="CloudEvent{TData}"/> payload into <see cref="IOutbox"/>
    /// while preserving all CloudEvents v1.0 envelope attributes as <see cref="OutboxMessageMetadata"/>.
    /// </summary>
    /// <typeparam name="TData">The event payload type.</typeparam>
    /// <param name="outbox">The outbox service.</param>
    /// <param name="cloudEvent">The CloudEvent to persist.</param>
    /// <param name="transaction">The active transaction context.</param>
    /// <param name="deliverAt">Optional scheduled delivery timestamp.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) store operation.</returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="outbox"/>, <paramref name="cloudEvent"/>, or <paramref name="transaction"/> is <see langword="null"/>.
    /// </exception>
    public static ValueTask StoreCloudEventAsync<TData>(
        this IOutbox outbox,
        CloudEvent<TData> cloudEvent,
        IOutboxTransactionContext transaction,
        DateTimeOffset? deliverAt = null,
        CancellationToken cancellationToken = default)
        where TData : notnull
    {
        ArgumentNullException.ThrowIfNull(outbox);
        ArgumentNullException.ThrowIfNull(cloudEvent);
        ArgumentNullException.ThrowIfNull(transaction);

        var entries = BuildMetadataEntries(cloudEvent);
        var metadata = new OutboxMessageMetadata(
            correlationId: cloudEvent.CorrelationId,
            causationId: cloudEvent.CausationId,
            messageType: cloudEvent.Type,
            tenantId: cloudEvent.TenantId,
            companyId: TryGetCompanyId(cloudEvent),
            entries: entries);

        return outbox.StoreAsync(
            cloudEvent.Data,
            transaction,
            metadata,
            deliverAt,
            cancellationToken);
    }

    private static OutboxMessage ToOutboxMessageCore<TData>(CloudEvent<TData> cloudEvent, byte[] payloadBytes)
    {
        var id = Guid.TryParse(cloudEvent.Id, out var parsedId) ? parsedId : Guid.NewGuid();
        var createdAt = cloudEvent.Time ?? DateTimeOffset.UtcNow;
        var entries = BuildMetadataEntries(cloudEvent);
        var headersBytes = SerializeEntriesToJson(entries);

        return new OutboxMessage(
            Id: id,
            MessageType: cloudEvent.Type,
            Payload: payloadBytes,
            CorrelationId: cloudEvent.CorrelationId,
            CausationId: cloudEvent.CausationId,
            Headers: headersBytes,
            CreatedAt: createdAt,
            ProcessedAt: null,
            DeliverAt: null,
            Status: OutboxMessageStatus.Pending,
            RetryCount: 0,
            Error: null)
        {
            TenantId = cloudEvent.TenantId,
            CompanyId = TryGetCompanyId(cloudEvent)
        };
    }

    private static MetadataEntry[] BuildMetadataEntries<TData>(CloudEvent<TData> cloudEvent)
    {
        var list = new List<MetadataEntry>
        {
            new("ce-specversion", cloudEvent.SpecVersion),
            new("ce-id", cloudEvent.Id),
            new("ce-source", cloudEvent.Source.ToString())
        };

        if (!string.IsNullOrWhiteSpace(cloudEvent.Subject))
        {
            list.Add(new MetadataEntry("ce-subject", cloudEvent.Subject));
        }

        if (!string.IsNullOrWhiteSpace(cloudEvent.DataContentType))
        {
            list.Add(new MetadataEntry("ce-datacontenttype", cloudEvent.DataContentType));
        }

        if (cloudEvent.DataSchema is not null)
        {
            list.Add(new MetadataEntry("ce-dataschema", cloudEvent.DataSchema.ToString()));
        }

        if (cloudEvent.ExtensionAttributes is not null)
        {
            foreach (var (key, value) in cloudEvent.ExtensionAttributes)
            {
                var normalized = NormalizeValue(value);
                if (normalized is not null)
                {
                    list.Add(new MetadataEntry(key, normalized));
                }
            }
        }

        return list.ToArray();
    }

    private static string? TryGetCompanyId<TData>(CloudEvent<TData> cloudEvent)
    {
        if (cloudEvent.ExtensionAttributes is null)
        {
            return null;
        }

        if (cloudEvent.ExtensionAttributes.TryGetValue("companyid", out var val))
        {
            return NormalizeValue(val);
        }

        return null;
    }

    private static string? NormalizeValue(object? value) =>
        value switch
        {
            null => null,
            bool b => b ? "true" : "false",
            JsonElement je => je.ValueKind switch
            {
                JsonValueKind.Null or JsonValueKind.Undefined => null,
                JsonValueKind.True => "true",
                JsonValueKind.False => "false",
                JsonValueKind.String => je.GetString(),
                _ => je.GetRawText()
            },
            IFormattable formattable => formattable.ToString(null, CultureInfo.InvariantCulture),
            _ => value.ToString()
        };

    private static byte[] SerializeEntriesToJson(MetadataEntry[] entries)
    {
        var buffer = new System.Buffers.ArrayBufferWriter<byte>(256);
        using var writer = new Utf8JsonWriter(buffer);
        writer.WriteStartObject();
        for (int i = 0; i < entries.Length; i++)
        {
            writer.WriteString(entries[i].Key, entries[i].Value);
        }

        writer.WriteEndObject();
        writer.Flush();
        return buffer.WrittenSpan.ToArray();
    }
}
