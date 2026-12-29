// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Net;
using System.Text;
using System.Threading.Tasks;
using Amazon.SQS;
using Amazon.SQS.Model;
using EricksonLopez.Outbox.Serialization;

namespace EricksonLopez.Outbox.Brokers.AwsSqs;

/// <summary>
/// Provides a broker publisher implementation that dispatches outbox messages to Amazon Simple Queue Service (SQS).
/// </summary>
public sealed class AwsSqsBrokerPublisher : IBrokerPublisher
{
    private const int MaxSqsMessageAttributes = 10;
    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    private readonly IAmazonSQS _sqsClient;
    private readonly IOutboxSerializer? _serializer;
    private readonly string _queueUrl;

    /// <inheritdoc/>
    public string BrokerSystemName => "aws_sqs";

    /// <summary>
    /// Initializes a new instance of the <see cref="AwsSqsBrokerPublisher"/> class for raw outbox dispatching.
    /// </summary>
    /// <param name="sqsClient">The Amazon SQS client that communicates with the service.</param>
    /// <param name="queueUrl">The URL of the target SQS queue.</param>
    /// <exception cref="ArgumentNullException"><paramref name="sqsClient"/> or <paramref name="queueUrl"/> is <see langword="null"/>.</exception>
    public AwsSqsBrokerPublisher(IAmazonSQS sqsClient, string queueUrl)
    {
        _sqsClient = sqsClient ?? throw new ArgumentNullException(nameof(sqsClient));
        _queueUrl = queueUrl ?? throw new ArgumentNullException(nameof(queueUrl));
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="AwsSqsBrokerPublisher"/> class.
    /// </summary>
    /// <param name="sqsClient">The Amazon SQS client that communicates with the service.</param>
    /// <param name="serializer">The serializer that converts message payloads to byte arrays.</param>
    /// <param name="queueUrl">The URL of the target SQS queue.</param>
    /// <exception cref="ArgumentNullException"><paramref name="sqsClient"/>, <paramref name="serializer"/>, or <paramref name="queueUrl"/> is <see langword="null"/>.</exception>
    public AwsSqsBrokerPublisher(IAmazonSQS sqsClient, IOutboxSerializer serializer, string queueUrl)
        : this(sqsClient, queueUrl)
    {
        _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
    }

    /// <summary>
    /// Publishes a strongly-typed message envelope to the target Amazon SQS queue.
    /// </summary>
    /// <typeparam name="T">The type of the message payload.</typeparam>
    /// <param name="message">The message envelope containing payload and metadata.</param>
    /// <param name="context">The context governing the dispatch operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous operation.
    /// The result contains the <see cref="DispatchResult"/> outcome.
    /// </returns>
    public async ValueTask<DispatchResult> PublishAsync<T>(MessageEnvelope<T> message, DispatchContext context) where T : notnull
    {
        try
        {
            var resolvedQueueUrl = context.ResolveDestination(
                message.Metadata.TenantId,
                _queueUrl,
                message.Metadata.MessageType ?? typeof(T).Name);
            var request = CreateSendMessageRequest(message, resolvedQueueUrl);
            await _sqsClient.SendMessageAsync(request, context.CancellationToken).ConfigureAwait(false);
            return DispatchResult.Ok();
        }
        catch (OperationCanceledException ex) when (context.CancellationToken.IsCancellationRequested)
        {
            return DispatchResult.FailAndRetry(ex, incrementRetryCount: false);
        }
        catch (AmazonSQSException ex) when (IsTransientSqsError(ex))
        {
            return DispatchResult.FailAndRetry(ex);
        }
        catch (Exception ex)
        {
            return DispatchResult.FailFatal(ex);
        }
    }

    /// <summary>
    /// Publishes a batch of strongly-typed message envelopes to Amazon SQS in chunks of up to 10 messages per destination queue.
    /// </summary>
    /// <typeparam name="T">The type of the message payload.</typeparam>
    /// <param name="messages">The read-only list of message envelopes to publish.</param>
    /// <param name="context">The context governing the dispatch operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous operation.
    /// The result contains a list of <see cref="DispatchResult"/> outcomes matching <paramref name="messages"/>.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="messages"/> is <see langword="null"/>.</exception>
    public async ValueTask<IReadOnlyList<DispatchResult>> PublishBatchAsync<T>(IReadOnlyList<MessageEnvelope<T>> messages, DispatchContext context) where T : notnull
    {
        ArgumentNullException.ThrowIfNull(messages);
        var results = new List<DispatchResult>(messages.Count);

        try
        {
            const int MaxBatchSize = 10;
            var groups = new Dictionary<string, List<MessageEnvelope<T>>>(StringComparer.Ordinal);
            for (int i = 0; i < messages.Count; i++)
            {
                var msg = messages[i];
                var resolvedQueueUrl = context.ResolveDestination(
                    msg.Metadata.TenantId,
                    _queueUrl,
                    msg.Metadata.MessageType ?? typeof(T).Name);

                if (!groups.TryGetValue(resolvedQueueUrl, out var group))
                {
                    group = new List<MessageEnvelope<T>>();
                    groups[resolvedQueueUrl] = group;
                }

                group.Add(msg);
            }

            foreach (var (resolvedQueueUrl, groupMessages) in groups)
            {
                for (int offset = 0; offset < groupMessages.Count; offset += MaxBatchSize)
                {
                    int chunkCount = Math.Min(MaxBatchSize, groupMessages.Count - offset);
                    var entries = new List<SendMessageBatchRequestEntry>(chunkCount);

                    for (int i = 0; i < chunkCount; i++)
                    {
                        var msg = groupMessages[offset + i];
                        var req = CreateSendMessageRequest(msg, resolvedQueueUrl);
                        entries.Add(new SendMessageBatchRequestEntry
                        {
                            Id = i.ToString(CultureInfo.InvariantCulture),
                            MessageBody = req.MessageBody,
                            MessageAttributes = req.MessageAttributes,
                            MessageGroupId = req.MessageGroupId,
                            MessageDeduplicationId = req.MessageDeduplicationId
                        });
                    }

                    var batchRequest = new SendMessageBatchRequest
                    {
                        QueueUrl = resolvedQueueUrl,
                        Entries = entries
                    };

                    var response = await _sqsClient.SendMessageBatchAsync(batchRequest, context.CancellationToken).ConfigureAwait(false);
                    if (response.Failed is { Count: > 0 })
                    {
                        throw new InvalidOperationException($"SQS Batch Send failed for {response.Failed.Count} messages.");
                    }
                }
            }

            for (int i = 0; i < messages.Count; i++)
            {
                results.Add(DispatchResult.Ok());
            }
        }
        catch (Exception ex)
        {
            for (int i = results.Count; i < messages.Count; i++)
            {
                results.Add(DispatchResult.FailAndRetry(ex));
            }
        }

        return results;
    }

    private SendMessageRequest CreateSendMessageRequest<T>(MessageEnvelope<T> message, string resolvedQueueUrl) where T : notnull
    {
        if (_serializer is null)
        {
            throw new InvalidOperationException("An IOutboxSerializer instance is required for typed SQS publishing.");
        }

        var payloadMemory = _serializer.Serialize(message.Payload);
        var body = Convert.ToBase64String(payloadMemory.Span);

        var request = new SendMessageRequest
        {
            QueueUrl = resolvedQueueUrl,
            MessageBody = body,
            MessageAttributes = new Dictionary<string, MessageAttributeValue>(StringComparer.Ordinal)
        };

        if (IsFifoQueue(resolvedQueueUrl))
        {
            request.MessageGroupId = message.Metadata.CorrelationId ?? message.Metadata.TenantId ?? "default-group";
            request.MessageDeduplicationId = message.Metadata.CausationId ?? Guid.NewGuid().ToString();
        }

        TryAddStringAttribute(request.MessageAttributes, "CorrelationId", message.Metadata.CorrelationId);
        TryAddStringAttribute(request.MessageAttributes, "MessageType", message.Metadata.MessageType);
        TryAddStringAttribute(request.MessageAttributes, "TenantId", message.Metadata.TenantId);

        foreach (var header in message.Metadata.Entries.Span)
        {
            TryAddStringAttribute(request.MessageAttributes, header.Key, header.Value);
        }

        return request;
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
            var resolvedQueueUrl = context.ResolveDestination(tenantId, _queueUrl, messageType);

            var (body, isBase64) = EncodeSqsSafeBody(message.Payload.Span);
            var attributes = new Dictionary<string, MessageAttributeValue>(StringComparer.Ordinal);

            TryAddStringAttribute(attributes, "MessageType", message.MessageType);
            TryAddStringAttribute(attributes, "MessageId", message.Id.ToString());
            TryAddStringAttribute(attributes, "CorrelationId", metadata.CorrelationId ?? message.CorrelationId);
            TryAddStringAttribute(attributes, "CausationId", metadata.CausationId ?? message.CausationId);
            TryAddStringAttribute(attributes, "TenantId", tenantId);
            if (isBase64)
            {
                TryAddStringAttribute(attributes, "ContentEncoding", "base64");
            }

            foreach (var header in metadata.Entries.Span)
            {
                TryAddStringAttribute(attributes, header.Key, header.Value);
            }

            var request = new SendMessageRequest
            {
                QueueUrl = resolvedQueueUrl,
                MessageBody = body,
                MessageAttributes = attributes
            };

            if (IsFifoQueue(resolvedQueueUrl))
            {
                request.MessageGroupId = message.CorrelationId
                    ?? metadata.CorrelationId
                    ?? message.TenantId
                    ?? metadata.TenantId
                    ?? (string.IsNullOrWhiteSpace(message.MessageType) ? "default-group" : message.MessageType);
                request.MessageDeduplicationId = message.Id.ToString();
            }

            await _sqsClient.SendMessageAsync(request, context.CancellationToken).ConfigureAwait(false);
            return DispatchResult.Ok();
        }
        catch (OperationCanceledException ex) when (context.CancellationToken.IsCancellationRequested)
        {
            return DispatchResult.FailAndRetry(ex, incrementRetryCount: false);
        }
        catch (AmazonSQSException ex) when (!IsTransientSqsError(ex) && ex.StatusCode != 0)
        {
            return DispatchResult.FailFatal(ex);
        }
        catch (Exception ex)
        {
            return DispatchResult.FailAndRetry(ex);
        }
    }

    private static bool IsFifoQueue(string queueUrl) =>
        queueUrl.EndsWith(".fifo", StringComparison.OrdinalIgnoreCase);

    private static bool IsTransientSqsError(AmazonSQSException ex) =>
        ex.StatusCode >= HttpStatusCode.InternalServerError ||
        ex.StatusCode == HttpStatusCode.TooManyRequests ||
        ex.StatusCode == HttpStatusCode.RequestTimeout;

    private static void TryAddStringAttribute(Dictionary<string, MessageAttributeValue> attributes, string? key, string? value)
    {
        if (string.IsNullOrWhiteSpace(key) || string.IsNullOrEmpty(value))
        {
            return;
        }

        if (!attributes.ContainsKey(key) && attributes.Count >= MaxSqsMessageAttributes)
        {
            return;
        }

        attributes[key] = new MessageAttributeValue { DataType = "String", StringValue = value };
    }

    private static (string Body, bool IsBase64) EncodeSqsSafeBody(ReadOnlySpan<byte> payload)
    {
        if (payload.IsEmpty)
        {
            return (string.Empty, false);
        }

        try
        {
            string decoded = StrictUtf8.GetString(payload);
            for (int i = 0; i < decoded.Length; i++)
            {
                char c = decoded[i];
                bool validXmlChar = c == '\t' || c == '\n' || c == '\r' || (c >= '\u0020' && c <= '\uD7FF') || (c >= '\uE000' && c <= '\uFFFD');
                if (!validXmlChar)
                {
                    return (Convert.ToBase64String(payload), true);
                }
            }

            return (decoded, false);
        }
        catch (DecoderFallbackException)
        {
            return (Convert.ToBase64String(payload), true);
        }
    }
}
