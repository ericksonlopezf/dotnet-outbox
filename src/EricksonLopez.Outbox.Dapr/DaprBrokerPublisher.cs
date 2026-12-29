// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Text.Unicode;
using System.Threading.Tasks;
using Dapr.Client;

namespace EricksonLopez.Outbox.Dapr;

/// <summary>
/// Provides a broker publisher implementation that dispatches raw outbox message bytes using the Dapr Pub/Sub component API.
/// </summary>
public sealed class DaprBrokerPublisher : IBrokerPublisher
{
    private readonly DaprClient _daprClient;
    private readonly string _pubsubName;

    /// <summary>
    /// Initializes a new instance of the <see cref="DaprBrokerPublisher"/> class.
    /// </summary>
    /// <param name="daprClient">The Dapr client instance.</param>
    /// <param name="pubsubName">The name of the configured Dapr Pub/Sub component (default: "pubsub").</param>
    /// <exception cref="ArgumentNullException"><paramref name="daprClient"/> is <see langword="null"/>.</exception>
    public DaprBrokerPublisher(DaprClient daprClient, string pubsubName = "pubsub")
    {
        _daprClient = daprClient ?? throw new ArgumentNullException(nameof(daprClient));
        _pubsubName = string.IsNullOrWhiteSpace(pubsubName) ? "pubsub" : pubsubName;
    }

    /// <inheritdoc/>
    public string BrokerSystemName => "dapr";

    /// <inheritdoc/>
    public async ValueTask<DispatchResult> PublishRawAsync(
        OutboxMessage message,
        OutboxMessageMetadata metadata,
        DispatchContext context)
    {
        ArgumentNullException.ThrowIfNull(message);

        try
        {
            var topic = message.MessageType;
            var daprMetadata = new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["messageId"] = message.Id.ToString(),
                ["cloudevent.id"] = message.Id.ToString()
            };

            var correlationId = !string.IsNullOrEmpty(metadata.CorrelationId)
                ? metadata.CorrelationId
                : message.CorrelationId;
            if (!string.IsNullOrEmpty(correlationId))
            {
                daprMetadata["correlationId"] = correlationId;
            }

            var causationId = !string.IsNullOrEmpty(metadata.CausationId)
                ? metadata.CausationId
                : message.CausationId;
            if (!string.IsNullOrEmpty(causationId))
            {
                daprMetadata["causationId"] = causationId;
            }

            var tenantId = !string.IsNullOrWhiteSpace(metadata.TenantId)
                ? metadata.TenantId
                : message.TenantId;
            if (!string.IsNullOrWhiteSpace(tenantId))
            {
                daprMetadata["x-tenant-id"] = tenantId;
            }

            var companyId = !string.IsNullOrWhiteSpace(metadata.CompanyId)
                ? metadata.CompanyId
                : message.CompanyId;
            if (!string.IsNullOrWhiteSpace(companyId))
            {
                daprMetadata["x-company-id"] = companyId;
            }

            foreach (var entry in metadata.Entries.Span)
            {
                daprMetadata[entry.Key] = entry.Value;
            }

            var contentType = ResolveContentType(message.Payload.Span, daprMetadata);
            if (!string.Equals(contentType, "application/json", StringComparison.OrdinalIgnoreCase))
            {
                daprMetadata.TryAdd("rawPayload", "true");
            }

            await _daprClient.PublishByteEventAsync(
                _pubsubName,
                topic,
                message.Payload,
                contentType,
                daprMetadata,
                context.CancellationToken).ConfigureAwait(false);

            return DispatchResult.Ok();
        }
        catch (OperationCanceledException ex)
        {
            return DispatchResult.FailAndRetry(ex, incrementRetryCount: false);
        }
        catch (Exception ex)
        {
            return DispatchResult.FailAndRetry(ex);
        }
    }

    private static string ResolveContentType(ReadOnlySpan<byte> payload, Dictionary<string, string> metadata)
    {
        if (metadata.TryGetValue("content-type", out var ct) && !string.IsNullOrWhiteSpace(ct))
        {
            return ct;
        }

        if (metadata.TryGetValue("contentType", out var ctCamel) && !string.IsNullOrWhiteSpace(ctCamel))
        {
            return ctCamel;
        }

        if (!payload.IsEmpty && Utf8.IsValid(payload))
        {
            for (int i = 0; i < payload.Length; i++)
            {
                byte b = payload[i];
                if (b is (byte)' ' or (byte)'\t' or (byte)'\r' or (byte)'\n')
                {
                    continue;
                }

                if (b is (byte)'{' or (byte)'[' or (byte)'"' or (byte)'t' or (byte)'f' or (byte)'n' or (byte)'-' or (>= (byte)'0' and <= (byte)'9'))
                {
                    return "application/json";
                }

                break;
            }
        }

        return "application/octet-stream";
    }
}
