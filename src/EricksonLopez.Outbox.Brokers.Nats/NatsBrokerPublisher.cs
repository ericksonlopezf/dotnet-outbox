// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Serialization;
using NATS.Client.Core;

namespace EricksonLopez.Outbox.Brokers.Nats;

/// <summary>
/// Provides a broker publisher implementation that dispatches outbox messages to NATS using the official NATS.Net v2 client.
/// </summary>
public sealed class NatsBrokerPublisher : IBrokerPublisher
{
    private readonly INatsConnection _connection;
    private readonly IOutboxSerializer? _serializer;

    /// <inheritdoc/>
    public string BrokerSystemName => "nats";

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsBrokerPublisher"/> class.
    /// </summary>
    /// <param name="connection">The NATS connection client.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connection"/> is <see langword="null"/>.</exception>
    public NatsBrokerPublisher(INatsConnection connection)
    {
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsBrokerPublisher"/> class with an explicit payload serializer.
    /// </summary>
    /// <param name="connection">The NATS connection client.</param>
    /// <param name="serializer">The serializer used for strongly-typed envelope publishing.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connection"/> or <paramref name="serializer"/> is <see langword="null"/>.</exception>
    public NatsBrokerPublisher(INatsConnection connection, IOutboxSerializer serializer)
        : this(connection)
    {
        _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
    }

    /// <summary>
    /// Publishes a strongly-typed message envelope to a NATS subject.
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
            var messageType = message.Metadata.MessageType ?? typeof(T).Name;
            var baseSubject = ValidateSubject(messageType);
            var subject = ValidateSubject(context.ResolveDestination(message.Metadata.TenantId, baseSubject, messageType));
            var headers = BuildHeaders(message.Metadata, messageId: null, messageType: null);

            if (_serializer is not null)
            {
                var serialized = _serializer.Serialize(message.Payload);
                byte[] bytes = GetOrCopyByteArray(serialized);
                await _connection.PublishAsync(
                    subject,
                    bytes,
                    headers: headers,
                    cancellationToken: context.CancellationToken).ConfigureAwait(false);
            }
            else
            {
                await _connection.PublishAsync(
                    subject,
                    message,
                    headers: headers,
                    cancellationToken: context.CancellationToken).ConfigureAwait(false);
            }

            return DispatchResult.Ok();
        }
        catch (OperationCanceledException ex) when (context.CancellationToken.IsCancellationRequested)
        {
            return DispatchResult.FailAndRetry(ex, incrementRetryCount: false);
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
    /// Publishes a batch of strongly-typed message envelopes sequentially to NATS.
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
            var tenantId = metadata.TenantId ?? message.TenantId;
            var baseSubject = ValidateSubject(message.MessageType);
            var subject = ValidateSubject(context.ResolveDestination(tenantId, baseSubject, message.MessageType));
            var headers = BuildHeaders(
                metadata,
                messageId: message.Id.ToString(),
                messageType: message.MessageType,
                tenantId: tenantId,
                companyId: metadata.CompanyId ?? message.CompanyId);

            byte[] payloadBytes = GetOrCopyByteArray(message.Payload);

            await _connection.PublishAsync(
                subject: subject,
                data: payloadBytes,
                headers: headers,
                cancellationToken: context.CancellationToken).ConfigureAwait(false);

            return DispatchResult.Ok();
        }
        catch (OperationCanceledException ex) when (context.CancellationToken.IsCancellationRequested)
        {
            return DispatchResult.FailAndRetry(ex, incrementRetryCount: false);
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

    private static string ValidateSubject(string subject)
    {
        if (string.IsNullOrWhiteSpace(subject))
        {
            throw new ArgumentException("NATS subject cannot be null or whitespace.", nameof(subject));
        }

        for (int i = 0; i < subject.Length; i++)
        {
            char c = subject[i];
            if (char.IsWhiteSpace(c) || char.IsControl(c) || c == '*' || c == '>')
            {
                throw new ArgumentException($"Invalid NATS publish subject '{subject}'.", nameof(subject));
            }
        }

        return subject;
    }

    private static byte[] GetOrCopyByteArray(ReadOnlyMemory<byte> memory)
    {
        if (MemoryMarshal.TryGetArray(memory, out var segment) &&
            segment.Array is not null &&
            segment.Offset == 0 &&
            segment.Count == segment.Array.Length)
        {
            return segment.Array;
        }

        return memory.ToArray();
    }

    private static NatsHeaders BuildHeaders(
        OutboxMessageMetadata metadata,
        string? messageId,
        string? messageType,
        string? tenantId = null,
        string? companyId = null)
    {
        var headers = new NatsHeaders();

        if (!string.IsNullOrEmpty(messageId))
        {
            headers["Nats-Msg-Id"] = messageId;
        }

        if (!string.IsNullOrEmpty(messageType))
        {
            headers["X-Message-Type"] = messageType;
        }

        if (metadata.CorrelationId is not null)
        {
            headers["X-Correlation-Id"] = metadata.CorrelationId;
        }

        if (metadata.CausationId is not null)
        {
            headers["X-Causation-Id"] = metadata.CausationId;
        }

        if (!string.IsNullOrEmpty(tenantId))
        {
            headers["X-Tenant-Id"] = tenantId;
        }

        if (!string.IsNullOrEmpty(companyId))
        {
            headers["X-Company-Id"] = companyId;
        }

        foreach (var entry in metadata.Entries.Span)
        {
            headers[entry.Key] = entry.Value;
        }

        return headers;
    }
}
