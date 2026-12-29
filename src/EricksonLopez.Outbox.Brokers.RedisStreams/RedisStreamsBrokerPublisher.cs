// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Text;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Serialization;
using StackExchange.Redis;

namespace EricksonLopez.Outbox.Brokers.RedisStreams;

/// <summary>
/// Provides a broker publisher implementation that dispatches outbox messages to Redis Streams using StackExchange.Redis.
/// </summary>
public sealed class RedisStreamsBrokerPublisher : IBrokerPublisher
{
    private readonly IConnectionMultiplexer _redis;
    private readonly IOutboxSerializer? _serializer;
    private readonly int? _maxStreamLength;

    /// <inheritdoc/>
    public string BrokerSystemName => "redis";

    /// <summary>
    /// Initializes a new instance of the <see cref="RedisStreamsBrokerPublisher"/> class.
    /// </summary>
    /// <param name="redis">The Redis connection multiplexer.</param>
    /// <param name="maxStreamLength">The maximum length of the Redis stream. Pass 0 or negative to disable MAXLEN trimming.</param>
    /// <exception cref="ArgumentNullException"><paramref name="redis"/> is <see langword="null"/>.</exception>
    public RedisStreamsBrokerPublisher(IConnectionMultiplexer redis, int maxStreamLength = 10_000)
    {
        _redis = redis ?? throw new ArgumentNullException(nameof(redis));
        _maxStreamLength = maxStreamLength > 0 ? maxStreamLength : null;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="RedisStreamsBrokerPublisher"/> class with an explicit serializer and optional stream length cap.
    /// </summary>
    /// <param name="redis">The Redis connection multiplexer.</param>
    /// <param name="serializer">The serializer used for strongly-typed envelope publishing.</param>
    /// <param name="maxStreamLength">Optional maximum stream length; defaults to <see langword="null"/> (no unread backlog eviction).</param>
    /// <exception cref="ArgumentNullException"><paramref name="redis"/> or <paramref name="serializer"/> is <see langword="null"/>.</exception>
    public RedisStreamsBrokerPublisher(IConnectionMultiplexer redis, IOutboxSerializer serializer, int? maxStreamLength = null)
    {
        _redis = redis ?? throw new ArgumentNullException(nameof(redis));
        _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        _maxStreamLength = maxStreamLength is > 0 ? maxStreamLength : null;
    }

    /// <summary>
    /// Publishes a strongly-typed message envelope to a Redis Stream.
    /// </summary>
    /// <typeparam name="T">The type of the message payload.</typeparam>
    /// <param name="message">The message envelope containing payload and metadata.</param>
    /// <param name="context">The context governing the dispatch operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous operation.
    /// The result contains the <see cref="DispatchResult"/> outcome.
    /// </returns>
    public async ValueTask<DispatchResult> PublishAsync<T>(
        MessageEnvelope<T> message,
        DispatchContext context) where T : notnull
    {
        try
        {
            context.CancellationToken.ThrowIfCancellationRequested();

            var db = _redis.GetDatabase();
            var messageType = message.Metadata.MessageType ?? typeof(T).Name;
            var baseStreamKey = BuildStreamKey(messageType);
            var streamKey = context.ResolveDestination(message.Metadata.TenantId, baseStreamKey, messageType);
            ReadOnlyMemory<byte> payloadBytes = _serializer is not null
                ? _serializer.Serialize(message.Payload)
                : (message.Payload is string s
                    ? Encoding.UTF8.GetBytes(s)
                    : (message.Payload is byte[] b ? b : Encoding.UTF8.GetBytes(message.Payload.ToString() ?? string.Empty)));

            var fields = BuildFields(
                message.Metadata,
                payloadBytes,
                messageId: null,
                effectiveMessageType: message.Metadata.MessageType ?? string.Empty);

            await db.StreamAddAsync(
                streamKey,
                fields,
                maxLength: _maxStreamLength,
                useApproximateMaxLength: _maxStreamLength.HasValue).WaitAsync(context.CancellationToken).ConfigureAwait(false);

            return DispatchResult.Ok();
        }
        catch (OperationCanceledException ex) when (context.CancellationToken.IsCancellationRequested)
        {
            return DispatchResult.FailAndRetry(ex, incrementRetryCount: false);
        }
        catch (RedisServerException ex) when (IsFatalRedisServerError(ex))
        {
            return DispatchResult.FailFatal(ex);
        }
        catch (ArgumentException ex)
        {
            return DispatchResult.FailFatal(ex);
        }
        catch (Exception ex)
        {
            return DispatchResult.FailAndRetry(ex);
        }
    }

    /// <summary>
    /// Publishes a batch of strongly-typed message envelopes sequentially to Redis Streams.
    /// </summary>
    /// <typeparam name="T">The type of the message payload.</typeparam>
    /// <param name="messages">The read-only list of message envelopes to publish.</param>
    /// <param name="context">The context governing the dispatch operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous operation.
    /// The result contains a list of <see cref="DispatchResult"/> outcomes matching <paramref name="messages"/>.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="messages"/> is <see langword="null"/>.</exception>
    public async ValueTask<IReadOnlyList<DispatchResult>> PublishBatchAsync<T>(
        IReadOnlyList<MessageEnvelope<T>> messages,
        DispatchContext context) where T : notnull
    {
        ArgumentNullException.ThrowIfNull(messages);
        var results = new List<DispatchResult>(messages.Count);
        foreach (var message in messages)
        {
            results.Add(await PublishAsync(message, context).ConfigureAwait(false));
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
            context.CancellationToken.ThrowIfCancellationRequested();

            var db = _redis.GetDatabase();
            var tenantId = metadata.TenantId ?? message.TenantId;
            var baseStreamKey = BuildStreamKey(message.MessageType);
            var streamKey = context.ResolveDestination(tenantId, baseStreamKey, message.MessageType);
            var fields = BuildFields(
                metadata,
                message.Payload,
                messageId: message.Id.ToString(),
                effectiveMessageType: metadata.MessageType ?? message.MessageType,
                tenantId: tenantId,
                companyId: metadata.CompanyId ?? message.CompanyId);

            await db.StreamAddAsync(
                streamKey,
                fields,
                maxLength: _maxStreamLength,
                useApproximateMaxLength: _maxStreamLength.HasValue).WaitAsync(context.CancellationToken).ConfigureAwait(false);

            return DispatchResult.Ok();
        }
        catch (OperationCanceledException ex) when (context.CancellationToken.IsCancellationRequested)
        {
            return DispatchResult.FailAndRetry(ex, incrementRetryCount: false);
        }
        catch (RedisServerException ex) when (IsFatalRedisServerError(ex))
        {
            return DispatchResult.FailFatal(ex);
        }
        catch (ArgumentException ex)
        {
            return DispatchResult.FailFatal(ex);
        }
        catch (Exception ex)
        {
            return DispatchResult.FailAndRetry(ex);
        }
    }

    private static bool IsFatalRedisServerError(RedisServerException ex) =>
        ex.Message.Contains("WRONGTYPE", StringComparison.OrdinalIgnoreCase) ||
        ex.Message.Contains("NOPERM", StringComparison.OrdinalIgnoreCase) ||
        ex.Message.Contains("ERR syntax error", StringComparison.OrdinalIgnoreCase);

    private static string BuildStreamKey(string messageType)
    {
        if (string.IsNullOrWhiteSpace(messageType))
        {
            throw new ArgumentException("Redis stream messageType cannot be null or whitespace.", nameof(messageType));
        }

        return $"outbox:{messageType.Trim().Replace('.', ':').ToLowerInvariant()}";
    }

    private static NameValueEntry[] BuildFields(
        OutboxMessageMetadata metadata,
        ReadOnlyMemory<byte> payload,
        string? messageId,
        string effectiveMessageType,
        string? tenantId = null,
        string? companyId = null)
    {
        var fields = new List<NameValueEntry>(8 + metadata.Entries.Length)
        {
            new("payload", payload),
            new("message_type", effectiveMessageType)
        };

        if (!string.IsNullOrEmpty(messageId))
        {
            fields.Add(new NameValueEntry("message_id", messageId));
        }

        if (metadata.CorrelationId is not null)
        {
            fields.Add(new NameValueEntry("correlation_id", metadata.CorrelationId));
        }

        if (metadata.CausationId is not null)
        {
            fields.Add(new NameValueEntry("causation_id", metadata.CausationId));
        }

        if (!string.IsNullOrEmpty(tenantId))
        {
            fields.Add(new NameValueEntry("tenant_id", tenantId));
        }

        if (!string.IsNullOrEmpty(companyId))
        {
            fields.Add(new NameValueEntry("company_id", companyId));
        }

        foreach (var entry in metadata.Entries.Span)
        {
            if (entry.Key is "payload" or "message_type" or "message_id")
            {
                continue;
            }

            fields.Add(new NameValueEntry(entry.Key, entry.Value));
        }

        return fields.ToArray();
    }
}
