// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Azure.Messaging.ServiceBus;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Serialization;

namespace EricksonLopez.Outbox.Brokers.AzureServiceBus;

/// <summary>
/// Provides a broker publisher implementation that dispatches outbox messages to Azure Service Bus.
/// </summary>
public sealed class AzureServiceBusBrokerPublisher : IBrokerPublisher, ITypedBrokerPublisher, IAsyncDisposable
{
    private readonly ServiceBusSender? _sender;
    private readonly ServiceBusClient? _client;
    private readonly string _baseDestination;
    private readonly ConcurrentDictionary<string, ServiceBusSender>? _senderCache;
    private readonly IOutboxSerializer _serializer;

    /// <inheritdoc/>
    public string BrokerSystemName => "azure_service_bus";

    /// <summary>
    /// Initializes a new instance of the <see cref="AzureServiceBusBrokerPublisher"/> class with a pre-bound sender.
    /// </summary>
    /// <param name="sender">The Azure Service Bus sender client.</param>
    /// <param name="serializer">The serializer that converts message payloads to byte arrays.</param>
    /// <exception cref="ArgumentNullException"><paramref name="sender"/> or <paramref name="serializer"/> is <see langword="null"/>.</exception>
    public AzureServiceBusBrokerPublisher(ServiceBusSender sender, IOutboxSerializer serializer)
    {
        _sender = sender ?? throw new ArgumentNullException(nameof(sender));
        _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        _baseDestination = string.IsNullOrWhiteSpace(sender.EntityPath) ? string.Empty : sender.EntityPath;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="AzureServiceBusBrokerPublisher"/> class with a <see cref="ServiceBusClient"/>
    /// capable of routing and caching senders dynamically per tenant destination.
    /// </summary>
    /// <param name="client">The Azure Service Bus client used to resolve senders per destination queue or topic.</param>
    /// <param name="queueOrTopicName">The default queue or topic name when no tenant override applies.</param>
    /// <param name="serializer">The serializer that converts message payloads to byte arrays.</param>
    /// <exception cref="ArgumentNullException"><paramref name="client"/> or <paramref name="serializer"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="queueOrTopicName"/> is <see langword="null"/>, empty, or white space.</exception>
    public AzureServiceBusBrokerPublisher(ServiceBusClient client, string queueOrTopicName, IOutboxSerializer serializer)
    {
        _client = client ?? throw new ArgumentNullException(nameof(client));
        ArgumentException.ThrowIfNullOrWhiteSpace(queueOrTopicName);
        _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        _baseDestination = queueOrTopicName;
        _senderCache = new ConcurrentDictionary<string, ServiceBusSender>(StringComparer.Ordinal);
    }

    /// <inheritdoc/>
    public async ValueTask<DispatchResult> PublishAsync<T>(MessageEnvelope<T> message, DispatchContext context) where T : notnull
    {
        try
        {
            var sender = ResolveSender(message.Metadata.TenantId, message.Metadata.MessageType ?? typeof(T).Name, context);
            var serviceBusMessage = CreateServiceBusMessage(message);
            await sender.SendMessageAsync(serviceBusMessage, context.CancellationToken).ConfigureAwait(false);
            return DispatchResult.Ok();
        }
        catch (OperationCanceledException ex) when (context.CancellationToken.IsCancellationRequested)
        {
            return DispatchResult.FailAndRetry(ex, incrementRetryCount: false);
        }
        catch (ServiceBusException ex) when (ex.IsTransient)
        {
            return DispatchResult.FailAndRetry(ex);
        }
        catch (Exception ex)
        {
            return DispatchResult.FailFatal(ex);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<DispatchResult>> PublishBatchAsync<T>(IReadOnlyList<MessageEnvelope<T>> messages, DispatchContext context) where T : notnull
    {
        ArgumentNullException.ThrowIfNull(messages);

        if (messages.Count == 0)
        {
            return Array.Empty<DispatchResult>();
        }

        try
        {
            var groups = new Dictionary<string, List<int>>(StringComparer.Ordinal);
            for (int i = 0; i < messages.Count; i++)
            {
                var dest = context.ResolveDestination(
                    messages[i].Metadata.TenantId,
                    _baseDestination,
                    messages[i].Metadata.MessageType ?? typeof(T).Name);

                if (!groups.TryGetValue(dest, out var indices))
                {
                    indices = new List<int>();
                    groups[dest] = indices;
                }

                indices.Add(i);
            }

            foreach (var (destination, indices) in groups)
            {
                var sender = ResolveSenderForDestination(destination);
                using var messageBatch = await sender.CreateMessageBatchAsync(context.CancellationToken).ConfigureAwait(false);

                foreach (var idx in indices)
                {
                    var sbMessage = CreateServiceBusMessage(messages[idx]);
                    EnsureMessageAdded(messageBatch, sbMessage);
                }

                await sender.SendMessagesAsync(messageBatch, context.CancellationToken).ConfigureAwait(false);
            }

            return messages.Select(_ => DispatchResult.Ok()).ToList();
        }
        catch (OperationCanceledException ex) when (context.CancellationToken.IsCancellationRequested)
        {
            return messages.Select(_ => DispatchResult.FailAndRetry(ex, incrementRetryCount: false)).ToList();
        }
        catch (ServiceBusException ex) when (ex.IsTransient)
        {
            return messages.Select(_ => DispatchResult.FailAndRetry(ex)).ToList();
        }
        catch (Exception ex)
        {
            return messages.Select(_ => DispatchResult.FailFatal(ex)).ToList();
        }
    }

    /// <inheritdoc/>
    public async ValueTask<DispatchResult> PublishRawAsync(
        OutboxMessage message,
        OutboxMessageMetadata metadata,
        DispatchContext context)
    {
        try
        {
            var correlationId = metadata.CorrelationId ?? message.CorrelationId;
            var causationId = metadata.CausationId ?? message.CausationId;
            var tenantId = metadata.TenantId ?? message.TenantId;
            var companyId = metadata.CompanyId ?? message.CompanyId;

            var sbMessage = new ServiceBusMessage(BinaryData.FromBytes(message.Payload))
            {
                MessageId = message.Id.ToString(),
                Subject = message.MessageType,
                CorrelationId = correlationId,
                ApplicationProperties = { ["MessageType"] = message.MessageType }
            };

            var sessionId = metadata.GetValue("SessionId");
            if (!string.IsNullOrEmpty(sessionId))
            {
                sbMessage.SessionId = sessionId;
            }

            if (!string.IsNullOrEmpty(causationId))
            {
                sbMessage.ApplicationProperties["CausationId"] = causationId;
            }

            if (!string.IsNullOrEmpty(tenantId))
            {
                sbMessage.ApplicationProperties["TenantId"] = tenantId;
            }

            if (!string.IsNullOrEmpty(companyId))
            {
                sbMessage.ApplicationProperties["CompanyId"] = companyId;
            }

            foreach (var header in metadata.Entries.Span)
            {
                sbMessage.ApplicationProperties[header.Key] = header.Value;
            }

            var sender = ResolveSender(tenantId, message.MessageType ?? string.Empty, context);
            await sender.SendMessageAsync(sbMessage, context.CancellationToken).ConfigureAwait(false);
            return DispatchResult.Ok();
        }
        catch (OperationCanceledException ex) when (context.CancellationToken.IsCancellationRequested)
        {
            return DispatchResult.FailAndRetry(ex, incrementRetryCount: false);
        }
        catch (ServiceBusException ex) when (ex.IsTransient)
        {
            return DispatchResult.FailAndRetry(ex);
        }
        catch (Exception ex)
        {
            return DispatchResult.FailFatal(ex);
        }
    }

    /// <summary>
    /// Asynchronously disposes any cached tenant-routed <see cref="ServiceBusSender"/> instances created from the <see cref="ServiceBusClient"/>.
    /// </summary>
    /// <remarks>
    /// Calling this method multiple times is safe; already removed senders are skipped, while an externally injected
    /// <see cref="ServiceBusSender"/> is not disposed by this publisher.
    /// </remarks>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous disposal operation.</returns>
    public async ValueTask DisposeAsync()
    {
        if (_senderCache is null)
        {
            return;
        }

        foreach (var kvp in _senderCache)
        {
            if (_senderCache.TryRemove(kvp.Key, out var cachedSender))
            {
                await cachedSender.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private ServiceBusSender ResolveSender(string? tenantId, string messageType, DispatchContext context)
    {
        var resolvedDestination = context.ResolveDestination(tenantId, _baseDestination, messageType);
        return ResolveSenderForDestination(resolvedDestination);
    }

    private ServiceBusSender ResolveSenderForDestination(string resolvedDestination)
    {
        if (_sender is not null && string.Equals(resolvedDestination, _baseDestination, StringComparison.Ordinal))
        {
            return _sender;
        }

        if (_client is not null && _senderCache is not null)
        {
            var target = string.IsNullOrWhiteSpace(resolvedDestination) ? _baseDestination : resolvedDestination;
            return _senderCache.GetOrAdd(target, static (dest, client) => client.CreateSender(dest), _client);
        }

        throw new InvalidOperationException(
            $"Cannot route message to tenant destination '{resolvedDestination}' because {nameof(AzureServiceBusBrokerPublisher)} was initialized with a fixed {nameof(ServiceBusSender)} without a {nameof(ServiceBusClient)}.");
    }

    private static void EnsureMessageAdded(ServiceBusMessageBatch batch, ServiceBusMessage message)
    {
        if (!batch.TryAddMessage(message))
        {
            throw new InvalidOperationException("Message batch is too large to fit in a single send.");
        }
    }

    private ServiceBusMessage CreateServiceBusMessage<T>(MessageEnvelope<T> message) where T : notnull
    {
        var payloadBytes = _serializer.Serialize(message.Payload);
        var sbMessage = new ServiceBusMessage(BinaryData.FromBytes(payloadBytes));

        var messageId = message.Metadata.GetValue("MessageId") ?? message.Metadata.GetValue("message_id");
        if (!string.IsNullOrEmpty(messageId))
        {
            sbMessage.MessageId = messageId;
        }

        if (!string.IsNullOrEmpty(message.Metadata.CorrelationId))
        {
            sbMessage.CorrelationId = message.Metadata.CorrelationId;
        }

        var sessionId = message.Metadata.GetValue("SessionId") ?? message.Metadata.CorrelationId;
        if (!string.IsNullOrEmpty(sessionId))
        {
            sbMessage.SessionId = sessionId;
        }

        if (!string.IsNullOrEmpty(message.Metadata.MessageType))
        {
            sbMessage.ApplicationProperties["MessageType"] = message.Metadata.MessageType;
            sbMessage.Subject = message.Metadata.MessageType;
        }

        if (!string.IsNullOrEmpty(message.Metadata.CausationId))
        {
            sbMessage.ApplicationProperties["CausationId"] = message.Metadata.CausationId;
        }

        if (!string.IsNullOrEmpty(message.Metadata.TenantId))
        {
            sbMessage.ApplicationProperties["TenantId"] = message.Metadata.TenantId;
        }

        if (!string.IsNullOrEmpty(message.Metadata.CompanyId))
        {
            sbMessage.ApplicationProperties["CompanyId"] = message.Metadata.CompanyId;
        }

        foreach (var header in message.Metadata.Entries.Span)
        {
            sbMessage.ApplicationProperties[header.Key] = header.Value;
        }

        return sbMessage;
    }
}
