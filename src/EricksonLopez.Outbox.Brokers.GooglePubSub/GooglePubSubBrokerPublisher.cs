// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Serialization;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;

namespace EricksonLopez.Outbox.Brokers.GooglePubSub;

/// <summary>
/// Provides a broker publisher implementation that dispatches outbox messages to Google Cloud Pub/Sub using the official Google.Cloud.PubSub.V1 client.
/// </summary>
public sealed class GooglePubSubBrokerPublisher : IBrokerPublisher
{
    private const int MaxPubSubAttributes = 100;

    private readonly PublisherServiceApiClient _client;
    private readonly string _projectId;
    private readonly Func<string, string> _topicNamingStrategy;
    private readonly IOutboxSerializer? _serializer;

    /// <inheritdoc/>
    public string BrokerSystemName => "gcp_pubsub";

    /// <summary>
    /// Initializes a new instance of the <see cref="GooglePubSubBrokerPublisher"/> class for raw outbox dispatching.
    /// </summary>
    /// <param name="client">The Google Cloud Pub/Sub publisher client.</param>
    /// <param name="projectId">The target Google Cloud project identifier.</param>
    /// <param name="topicNamingStrategy">An optional delegate mapping message type aliases to Pub/Sub topic names.</param>
    /// <exception cref="ArgumentNullException"><paramref name="client"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="projectId"/> is <see langword="null"/> or white space.</exception>
    public GooglePubSubBrokerPublisher(
        PublisherServiceApiClient client,
        string projectId,
        Func<string, string>? topicNamingStrategy = null)
    {
        _client = client ?? throw new ArgumentNullException(nameof(client));
        _projectId = string.IsNullOrWhiteSpace(projectId)
            ? throw new ArgumentException("projectId cannot be null or empty.", nameof(projectId))
            : projectId;

        _topicNamingStrategy = topicNamingStrategy
            ?? (alias => alias.Replace('.', '-').ToLowerInvariant());
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="GooglePubSubBrokerPublisher"/> class with an explicit serializer for typed publishing.
    /// </summary>
    /// <param name="client">The Google Cloud Pub/Sub publisher client.</param>
    /// <param name="projectId">The target Google Cloud project identifier.</param>
    /// <param name="serializer">The serializer used for strongly-typed envelope publishing.</param>
    /// <param name="topicNamingStrategy">An optional delegate mapping message type aliases to Pub/Sub topic names.</param>
    /// <exception cref="ArgumentNullException"><paramref name="client"/> or <paramref name="serializer"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="projectId"/> is <see langword="null"/> or white space.</exception>
    public GooglePubSubBrokerPublisher(
        PublisherServiceApiClient client,
        string projectId,
        IOutboxSerializer serializer,
        Func<string, string>? topicNamingStrategy = null)
        : this(client, projectId, topicNamingStrategy)
    {
        _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
    }

    /// <summary>
    /// Publishes a strongly-typed message envelope to Google Cloud Pub/Sub.
    /// </summary>
    /// <typeparam name="T">The type of the message payload.</typeparam>
    /// <param name="message">The message envelope containing payload and metadata.</param>
    /// <param name="context">The context governing the dispatch operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous operation.
    /// The result contains the <see cref="DispatchResult"/> outcome.
    /// </returns>
    /// <exception cref="NotSupportedException">No <see cref="IOutboxSerializer"/> was configured on this publisher instance.</exception>
    public async ValueTask<DispatchResult> PublishAsync<T>(
        MessageEnvelope<T> message,
        DispatchContext context) where T : notnull
    {
        if (_serializer is null)
        {
            throw new NotSupportedException(
                "Use PublishRawAsync for dispatcher-initiated publishing. " +
                "Strongly-typed publish via the Outbox stores the message first.");
        }

        try
        {
            var payload = _serializer.Serialize(message.Payload);
            var messageType = message.Metadata.MessageType ?? typeof(T).Name;
            var rawMsg = new OutboxMessage(
                Guid.NewGuid(),
                messageType,
                payload,
                message.Metadata.CorrelationId,
                message.Metadata.CausationId,
                ReadOnlyMemory<byte>.Empty,
                DateTimeOffset.UtcNow,
                null,
                null,
                OutboxMessageStatus.InFlight,
                0,
                null);
            return await PublishRawAsync(rawMsg, message.Metadata, context).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            return ClassifyException(ex, context);
        }
    }

    /// <summary>
    /// Publishes a batch of strongly-typed message envelopes sequentially to Google Cloud Pub/Sub.
    /// </summary>
    /// <typeparam name="T">The type of the message payload.</typeparam>
    /// <param name="messages">The read-only list of message envelopes to publish.</param>
    /// <param name="context">The context governing the dispatch operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous operation.
    /// The result contains a list of <see cref="DispatchResult"/> outcomes matching <paramref name="messages"/>.
    /// </returns>
    /// <exception cref="NotSupportedException">No <see cref="IOutboxSerializer"/> was configured on this publisher instance.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="messages"/> is <see langword="null"/>.</exception>
    public async ValueTask<IReadOnlyList<DispatchResult>> PublishBatchAsync<T>(
        IReadOnlyList<MessageEnvelope<T>> messages,
        DispatchContext context) where T : notnull
    {
        if (_serializer is null)
        {
            throw new NotSupportedException(
                "Use PublishRawAsync for dispatcher-initiated publishing. " +
                "Strongly-typed publish via the Outbox stores the message first.");
        }

        ArgumentNullException.ThrowIfNull(messages);
        var results = new List<DispatchResult>(messages.Count);
        foreach (var msg in messages)
        {
            results.Add(await PublishAsync(msg, context).ConfigureAwait(false));
        }

        return results;
    }

    /// <inheritdoc/>
    public async ValueTask<DispatchResult> PublishRawAsync(
        OutboxMessage message,
        OutboxMessageMetadata metadata,
        DispatchContext context)
    {
        ArgumentNullException.ThrowIfNull(message);

        try
        {
            var tenantId = metadata.TenantId ?? message.TenantId;
            var messageType = message.MessageType ?? string.Empty;
            var baseTopicId = _topicNamingStrategy(messageType);
            var resolvedTopic = context.ResolveDestination(tenantId, baseTopicId, messageType);
            var topicName = TopicName.TryParse(resolvedTopic, out var parsedTopicName) && parsedTopicName is not null
                ? parsedTopicName
                : TopicName.FromProjectTopic(_projectId, resolvedTopic);

            var pubsubMessage = new PubsubMessage
            {
                Data = ByteString.CopyFrom(message.Payload.Span)
            };

            TryAddAttribute(pubsubMessage, "message_id", message.Id.ToString());
            TryAddAttribute(pubsubMessage, "message_type", message.MessageType);
            TryAddAttribute(pubsubMessage, "correlation_id", metadata.CorrelationId ?? message.CorrelationId);
            TryAddAttribute(pubsubMessage, "causation_id", metadata.CausationId ?? message.CausationId);
            TryAddAttribute(pubsubMessage, "tenant_id", tenantId);
            TryAddAttribute(pubsubMessage, "company_id", metadata.CompanyId ?? message.CompanyId);

            foreach (var entry in metadata.Entries.Span)
            {
                if (string.Equals(entry.Key, "gcp-ordering-key", StringComparison.OrdinalIgnoreCase) && !string.IsNullOrEmpty(entry.Value))
                {
                    pubsubMessage.OrderingKey = entry.Value;
                    continue;
                }

                TryAddAttribute(pubsubMessage, entry.Key, entry.Value);
            }

            await _client.PublishAsync(topicName, new[] { pubsubMessage }, context.CancellationToken).ConfigureAwait(false);
            return DispatchResult.Ok();
        }
        catch (Exception ex)
        {
            return ClassifyException(ex, context);
        }
    }

    private static void TryAddAttribute(PubsubMessage msg, string? key, string? value)
    {
        if (string.IsNullOrWhiteSpace(key) || value is null)
        {
            return;
        }

        if (key.StartsWith("goog", StringComparison.OrdinalIgnoreCase))
        {
            return;
        }

        if (!msg.Attributes.ContainsKey(key) && msg.Attributes.Count >= MaxPubSubAttributes)
        {
            return;
        }

        msg.Attributes[key] = value;
    }

    private static DispatchResult ClassifyException(Exception ex, DispatchContext context)
    {
        if (ex is OperationCanceledException && context.CancellationToken.IsCancellationRequested)
        {
            return DispatchResult.FailAndRetry(ex, incrementRetryCount: false);
        }

        if (ex is RpcException rpcEx)
        {
            return rpcEx.StatusCode switch
            {
                StatusCode.InvalidArgument or
                StatusCode.NotFound or
                StatusCode.PermissionDenied or
                StatusCode.Unauthenticated or
                StatusCode.FailedPrecondition or
                StatusCode.Unimplemented => DispatchResult.FailFatal(rpcEx),
                _ => DispatchResult.FailAndRetry(rpcEx)
            };
        }

        return DispatchResult.FailAndRetry(ex);
    }
}
