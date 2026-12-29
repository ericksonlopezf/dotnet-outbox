// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading.Tasks;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Producer;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Serialization;

namespace EricksonLopez.Outbox.Brokers.AzureEventHubs;

/// <summary>
/// Provides a broker publisher implementation that dispatches outbox messages to Azure Event Hubs.
/// </summary>
public sealed class AzureEventHubsBrokerPublisher : IBrokerPublisher, ITypedBrokerPublisher, IAsyncDisposable
{
    private readonly EventHubProducerClient? _producerClient;
    private readonly Func<string, EventHubProducerClient>? _producerClientFactory;
    private readonly string _baseEventHubName;
    private readonly ConcurrentDictionary<string, EventHubProducerClient>? _producerCache;
    private readonly IOutboxSerializer? _serializer;

    /// <inheritdoc/>
    public string BrokerSystemName => "azure_event_hubs";

    /// <summary>
    /// Initializes a new instance of the <see cref="AzureEventHubsBrokerPublisher"/> class with a pre-bound producer client.
    /// </summary>
    /// <param name="producerClient">The Azure Event Hubs producer client.</param>
    /// <param name="serializer">The optional serializer for strongly typed publishing.</param>
    /// <exception cref="ArgumentNullException"><paramref name="producerClient"/> is <see langword="null"/>.</exception>
    public AzureEventHubsBrokerPublisher(EventHubProducerClient producerClient, IOutboxSerializer? serializer = null)
    {
        ArgumentNullException.ThrowIfNull(producerClient);
        _producerClient = producerClient;
        _serializer = serializer;
        _baseEventHubName = TryGetEventHubName(producerClient);
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="AzureEventHubsBrokerPublisher"/> class with a producer client factory
    /// capable of routing and caching clients dynamically per tenant Event Hub destination.
    /// </summary>
    /// <param name="defaultEventHubName">The default Event Hub name used when no tenant override applies.</param>
    /// <param name="producerClientFactory">The factory that creates an <see cref="EventHubProducerClient"/> for a resolved Event Hub name.</param>
    /// <param name="serializer">The optional serializer for strongly typed publishing.</param>
    /// <exception cref="ArgumentException"><paramref name="defaultEventHubName"/> is <see langword="null"/>, empty, or white space.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="producerClientFactory"/> is <see langword="null"/>.</exception>
    public AzureEventHubsBrokerPublisher(
        string defaultEventHubName,
        Func<string, EventHubProducerClient> producerClientFactory,
        IOutboxSerializer? serializer = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(defaultEventHubName);
        ArgumentNullException.ThrowIfNull(producerClientFactory);
        _baseEventHubName = defaultEventHubName;
        _producerClientFactory = producerClientFactory;
        _producerCache = new ConcurrentDictionary<string, EventHubProducerClient>(StringComparer.Ordinal);
        _serializer = serializer;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="AzureEventHubsBrokerPublisher"/> class using a namespace connection string
    /// and a default Event Hub name, resolving and caching producer clients per tenant Event Hub destination.
    /// </summary>
    /// <param name="connectionString">The Event Hubs namespace connection string.</param>
    /// <param name="defaultEventHubName">The default Event Hub name used when no tenant override applies.</param>
    /// <param name="serializer">The optional serializer for strongly typed publishing.</param>
    /// <exception cref="ArgumentException"><paramref name="connectionString"/> or <paramref name="defaultEventHubName"/> is <see langword="null"/>, empty, or white space.</exception>
    public AzureEventHubsBrokerPublisher(
        string connectionString,
        string defaultEventHubName,
        IOutboxSerializer? serializer = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        ArgumentException.ThrowIfNullOrWhiteSpace(defaultEventHubName);
        _baseEventHubName = defaultEventHubName;
        _producerClientFactory = hubName => new EventHubProducerClient(connectionString, hubName);
        _producerCache = new ConcurrentDictionary<string, EventHubProducerClient>(StringComparer.Ordinal);
        _serializer = serializer;
    }

    /// <inheritdoc/>
    public async ValueTask<DispatchResult> PublishAsync<T>(MessageEnvelope<T> message, DispatchContext context) where T : notnull
    {
        if (_serializer is null)
        {
            return DispatchResult.FailFatal(new InvalidOperationException("No IOutboxSerializer was provided for typed publishing."));
        }

        try
        {
            var producerClient = ResolveProducerClient(
                message.Metadata.TenantId,
                message.Metadata.MessageType ?? typeof(T).Name,
                context);
            var eventData = CreateTypedEventData(message);

            var options = new SendEventOptions();
            var partitionKey = ResolvePartitionKey(message.Metadata);
            if (!string.IsNullOrEmpty(partitionKey))
            {
                options.PartitionKey = partitionKey;
            }

            await producerClient.SendAsync(new[] { eventData }, options, context.CancellationToken).ConfigureAwait(false);
            return DispatchResult.Ok();
        }
        catch (OperationCanceledException ex) when (context.CancellationToken.IsCancellationRequested)
        {
            return DispatchResult.FailAndRetry(ex, incrementRetryCount: false);
        }
        catch (EventHubsException ex) when (ex.IsTransient)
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

        if (_serializer is null)
        {
            var fatal = DispatchResult.FailFatal(new InvalidOperationException("No IOutboxSerializer was provided for typed publishing."));
            var fatalResults = new DispatchResult[messages.Count];
            Array.Fill(fatalResults, fatal);
            return fatalResults;
        }

        var results = new DispatchResult[messages.Count];
        var completed = new bool[messages.Count];
        var groups = new Dictionary<(string Destination, string PartitionKey), List<int>>();

        for (int i = 0; i < messages.Count; i++)
        {
            var destination = context.ResolveDestination(
                messages[i].Metadata.TenantId,
                _baseEventHubName,
                messages[i].Metadata.MessageType ?? typeof(T).Name);
            var key = ResolvePartitionKey(messages[i].Metadata) ?? string.Empty;
            var groupKey = (destination, key);
            if (!groups.TryGetValue(groupKey, out var list))
            {
                list = new List<int>();
                groups[groupKey] = list;
            }

            list.Add(i);
        }

        foreach (var ((destination, partitionKey), indices) in groups)
        {
            var batchOptions = string.IsNullOrEmpty(partitionKey)
                ? new CreateBatchOptions()
                : new CreateBatchOptions { PartitionKey = partitionKey };

            EventDataBatch? currentBatch = null;
            try
            {
                var producerClient = ResolveProducerClientForDestination(destination);
                currentBatch = await producerClient.CreateBatchAsync(batchOptions, context.CancellationToken).ConfigureAwait(false);
                if (currentBatch is null)
                {
                    // Fallback for unconfigured test doubles where CreateBatchAsync is not stubbed
                    foreach (var idx in indices)
                    {
                        results[idx] = await PublishAsync(messages[idx], context).ConfigureAwait(false);
                        completed[idx] = true;
                    }

                    continue;
                }

                var pendingIndices = new List<int>(indices.Count);
                foreach (var idx in indices)
                {
                    EventData eventData;
                    try
                    {
                        eventData = CreateTypedEventData(messages[idx]);
                    }
                    catch (Exception serEx)
                    {
                        results[idx] = DispatchResult.FailFatal(serEx);
                        completed[idx] = true;
                        continue;
                    }

                    if (currentBatch is not null && currentBatch.TryAdd(eventData))
                    {
                        pendingIndices.Add(idx);
                        continue;
                    }

                    if (currentBatch is not null && currentBatch.Count > 0)
                    {
                        await producerClient.SendAsync(currentBatch, context.CancellationToken).ConfigureAwait(false);
                        foreach (var sentIdx in pendingIndices)
                        {
                            results[sentIdx] = DispatchResult.Ok();
                            completed[sentIdx] = true;
                        }

                        pendingIndices.Clear();
                        currentBatch.Dispose();
                        currentBatch = await producerClient.CreateBatchAsync(batchOptions, context.CancellationToken).ConfigureAwait(false);
                    }

                    if (currentBatch is null || !currentBatch.TryAdd(eventData))
                    {
                        results[idx] = DispatchResult.FailFatal(
                            new InvalidOperationException("Event payload exceeds the maximum Azure Event Hubs batch frame size."));
                        completed[idx] = true;
                    }
                    else
                    {
                        pendingIndices.Add(idx);
                    }
                }

                if (currentBatch is not null && pendingIndices.Count > 0)
                {
                    await producerClient.SendAsync(currentBatch, context.CancellationToken).ConfigureAwait(false);
                    foreach (var sentIdx in pendingIndices)
                    {
                        results[sentIdx] = DispatchResult.Ok();
                        completed[sentIdx] = true;
                    }
                }
            }
            catch (OperationCanceledException ex) when (context.CancellationToken.IsCancellationRequested)
            {
                FillIncomplete(results, completed, indices, DispatchResult.FailAndRetry(ex, incrementRetryCount: false));
            }
            catch (EventHubsException ex) when (ex.IsTransient)
            {
                FillIncomplete(results, completed, indices, DispatchResult.FailAndRetry(ex));
            }
            catch (Exception ex)
            {
                FillIncomplete(results, completed, indices, DispatchResult.FailFatal(ex));
            }
            finally
            {
                currentBatch?.Dispose();
            }
        }

        return results;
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

            var eventData = new EventData(message.Payload)
            {
                MessageId = message.Id.ToString()
            };

            eventData.Properties["MessageType"] = message.MessageType;

            if (!string.IsNullOrEmpty(correlationId))
            {
                eventData.CorrelationId = correlationId;
                eventData.Properties["CorrelationId"] = correlationId;
            }

            if (!string.IsNullOrEmpty(causationId))
            {
                eventData.Properties["CausationId"] = causationId;
            }

            if (!string.IsNullOrEmpty(tenantId))
            {
                eventData.Properties["TenantId"] = tenantId;
            }

            if (!string.IsNullOrEmpty(companyId))
            {
                eventData.Properties["CompanyId"] = companyId;
            }

            foreach (var header in metadata.Entries.Span)
            {
                eventData.Properties[header.Key] = header.Value;
            }

            var options = new SendEventOptions();
            var partitionKey = metadata.GetValue("PartitionKey") ?? correlationId ?? tenantId;
            if (!string.IsNullOrEmpty(partitionKey))
            {
                options.PartitionKey = partitionKey;
            }

            var producerClient = ResolveProducerClient(tenantId, message.MessageType ?? string.Empty, context);
            await producerClient.SendAsync(new[] { eventData }, options, context.CancellationToken).ConfigureAwait(false);
            return DispatchResult.Ok();
        }
        catch (OperationCanceledException ex) when (context.CancellationToken.IsCancellationRequested)
        {
            return DispatchResult.FailAndRetry(ex, incrementRetryCount: false);
        }
        catch (EventHubsException ex) when (ex.IsTransient)
        {
            return DispatchResult.FailAndRetry(ex);
        }
        catch (Exception ex)
        {
            return DispatchResult.FailFatal(ex);
        }
    }

    /// <summary>
    /// Asynchronously disposes any cached tenant-routed <see cref="EventHubProducerClient"/> instances created by the factory.
    /// </summary>
    /// <remarks>
    /// Calling this method multiple times is safe; already removed clients are skipped, while an externally injected
    /// <see cref="EventHubProducerClient"/> is not disposed by this publisher.
    /// </remarks>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous disposal operation.</returns>
    public async ValueTask DisposeAsync()
    {
        if (_producerCache is null)
        {
            return;
        }

        foreach (var kvp in _producerCache)
        {
            if (_producerCache.TryRemove(kvp.Key, out var cachedProducer))
            {
                await cachedProducer.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private EventHubProducerClient ResolveProducerClient(string? tenantId, string messageType, DispatchContext context)
    {
        var resolvedDestination = context.ResolveDestination(tenantId, _baseEventHubName, messageType);
        return ResolveProducerClientForDestination(resolvedDestination);
    }

    private EventHubProducerClient ResolveProducerClientForDestination(string resolvedDestination)
    {
        if (_producerClient is not null && string.Equals(resolvedDestination, _baseEventHubName, StringComparison.Ordinal))
        {
            return _producerClient;
        }

        if (_producerClientFactory is not null && _producerCache is not null)
        {
            var target = string.IsNullOrWhiteSpace(resolvedDestination) ? _baseEventHubName : resolvedDestination;
            return _producerCache.GetOrAdd(target, _producerClientFactory);
        }

        throw new InvalidOperationException(
            $"Cannot route message to tenant Event Hub '{resolvedDestination}' because {nameof(AzureEventHubsBrokerPublisher)} was initialized with a fixed {nameof(EventHubProducerClient)} without a producer client factory.");
    }

    private static string TryGetEventHubName(EventHubProducerClient producerClient)
    {
        try
        {
            var name = producerClient.EventHubName;
            return string.IsNullOrWhiteSpace(name) ? string.Empty : name;
        }
        catch (NullReferenceException)
        {
            // Uninitialized SDK test doubles (e.g. parameterless protected constructor mocks) have null internal Connection.
            return string.Empty;
        }
    }

    private static string? ResolvePartitionKey(OutboxMessageMetadata metadata) =>
        metadata.GetValue("PartitionKey") ?? metadata.CorrelationId ?? metadata.TenantId;

    private static void FillIncomplete(DispatchResult[] results, bool[] completed, List<int> indices, DispatchResult fallback)
    {
        foreach (var idx in indices)
        {
            if (!completed[idx])
            {
                results[idx] = fallback;
                completed[idx] = true;
            }
        }
    }

    private EventData CreateTypedEventData<T>(MessageEnvelope<T> message) where T : notnull
    {
        var payloadBytes = _serializer!.Serialize(message.Payload);
        var eventData = new EventData(payloadBytes);

        var messageId = message.Metadata.GetValue("MessageId") ?? message.Metadata.GetValue("message_id");
        if (!string.IsNullOrEmpty(messageId))
        {
            eventData.MessageId = messageId;
        }

        if (!string.IsNullOrEmpty(message.Metadata.CorrelationId))
        {
            eventData.CorrelationId = message.Metadata.CorrelationId;
            eventData.Properties["CorrelationId"] = message.Metadata.CorrelationId;
        }

        if (!string.IsNullOrEmpty(message.Metadata.MessageType))
        {
            eventData.Properties["MessageType"] = message.Metadata.MessageType;
        }

        if (!string.IsNullOrEmpty(message.Metadata.CausationId))
        {
            eventData.Properties["CausationId"] = message.Metadata.CausationId;
        }

        if (!string.IsNullOrEmpty(message.Metadata.TenantId))
        {
            eventData.Properties["TenantId"] = message.Metadata.TenantId;
        }

        if (!string.IsNullOrEmpty(message.Metadata.CompanyId))
        {
            eventData.Properties["CompanyId"] = message.Metadata.CompanyId;
        }

        foreach (var header in message.Metadata.Entries.Span)
        {
            eventData.Properties[header.Key] = header.Value;
        }

        return eventData;
    }
}
