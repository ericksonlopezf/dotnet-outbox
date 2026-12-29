// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Serialization;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

namespace EricksonLopez.Outbox.RabbitMQ;

/// <summary>
/// Provides a broker publisher implementation that dispatches outbox messages to a RabbitMQ exchange using the asynchronous client.
/// </summary>
public sealed class RabbitMQBrokerPublisher : IBrokerPublisher, ITypedBrokerPublisher, IDisposable
{
    private readonly IChannel _channel;
    private readonly IOutboxSerializer _serializer;
    private readonly string _exchangeName;
    private readonly SemaphoreSlim _channelGate = new(1, 1);
    private string? _activeMessageId;
    private Exception? _returnedError;
    private int _disposed;

    /// <inheritdoc/>
    public string BrokerSystemName => "rabbitmq";

    /// <summary>
    /// Initializes a new instance of the <see cref="RabbitMQBrokerPublisher"/> class.
    /// </summary>
    /// <param name="channel">The RabbitMQ communication channel.</param>
    /// <param name="serializer">The serializer that encodes the message payload.</param>
    /// <param name="exchangeName">The target exchange name for publishing messages.</param>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="channel"/>, <paramref name="serializer"/>, or <paramref name="exchangeName"/> is <see langword="null"/>.
    /// </exception>
    public RabbitMQBrokerPublisher(IChannel channel, IOutboxSerializer serializer, string exchangeName = "outbox.exchange")
    {
        _channel = channel ?? throw new ArgumentNullException(nameof(channel));
        _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        _exchangeName = exchangeName ?? throw new ArgumentNullException(nameof(exchangeName));
        _channel.BasicReturnAsync += OnBasicReturnAsync;
    }

    /// <inheritdoc/>
    public async ValueTask<DispatchResult> PublishAsync<T>(
        MessageEnvelope<T> message,
        DispatchContext context) where T : notnull
    {
        var lockAcquired = false;
        try
        {
            var messageId = message.Metadata.GetValue("MessageId")
                ?? message.Metadata.GetValue("message_id")
                ?? Guid.NewGuid().ToString();

            var properties = new BasicProperties
            {
                DeliveryMode = DeliveryModes.Persistent,
                MessageId = messageId,
                CorrelationId = message.Metadata.CorrelationId,
                Headers = new Dictionary<string, object?>()
            };

            if (!string.IsNullOrEmpty(message.Metadata.MessageType))
            {
                properties.Type = message.Metadata.MessageType;
            }

            if (!string.IsNullOrEmpty(message.Metadata.CausationId))
            {
                properties.Headers["causation_id"] = message.Metadata.CausationId;
            }

            if (!string.IsNullOrEmpty(message.Metadata.TenantId))
            {
                properties.Headers["tenant_id"] = message.Metadata.TenantId;
            }

            if (!string.IsNullOrEmpty(message.Metadata.CompanyId))
            {
                properties.Headers["company_id"] = message.Metadata.CompanyId;
            }

            foreach (var header in message.Metadata.Entries.Span)
            {
                properties.Headers[header.Key] = header.Value;
            }

            var payloadBytes = _serializer.Serialize(message.Payload);
            var messageType = message.Metadata.MessageType ?? string.Empty;
            var exchange = context.ResolveDestination(message.Metadata.TenantId, _exchangeName, messageType);

            await _channelGate.WaitAsync(context.CancellationToken).ConfigureAwait(false);
            lockAcquired = true;

            _activeMessageId = messageId;
            _returnedError = null;

            await _channel.BasicPublishAsync(
                exchange: exchange,
                routingKey: messageType,
                mandatory: true,
                basicProperties: properties,
                body: payloadBytes,
                cancellationToken: context.CancellationToken).ConfigureAwait(false);

            var returnedError = _returnedError;
            _activeMessageId = null;
            _returnedError = null;

            if (returnedError is not null)
            {
                return DispatchResult.FailFatal(returnedError);
            }

            return DispatchResult.Ok();
        }
        catch (OperationCanceledException ex) when (context.CancellationToken.IsCancellationRequested)
        {
            return DispatchResult.FailAndRetry(ex, incrementRetryCount: false);
        }
        catch (PublishReturnException ex)
        {
            return DispatchResult.FailFatal(ex);
        }
        catch (AlreadyClosedException ex) when (IsFatalAmqpReplyCode(ex.ShutdownReason?.ReplyCode))
        {
            return DispatchResult.FailFatal(ex);
        }
        catch (OperationInterruptedException ex) when (IsFatalAmqpReplyCode(ex.ShutdownReason?.ReplyCode))
        {
            return DispatchResult.FailFatal(ex);
        }
        catch (AuthenticationFailureException ex)
        {
            return DispatchResult.FailFatal(ex);
        }
        catch (WireFormattingException ex)
        {
            return DispatchResult.FailFatal(ex);
        }
        catch (Exception ex)
        {
            return DispatchResult.FailAndRetry(ex);
        }
        finally
        {
            if (lockAcquired)
            {
                _activeMessageId = null;
                _returnedError = null;
                _channelGate.Release();
            }
        }
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<DispatchResult>> PublishBatchAsync<T>(
        IReadOnlyList<MessageEnvelope<T>> messages,
        DispatchContext context) where T : notnull
    {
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
        var lockAcquired = false;
        try
        {
            var messageId = message.Id.ToString();
            var correlationId = metadata.CorrelationId ?? message.CorrelationId;
            var causationId = metadata.CausationId ?? message.CausationId;
            var tenantId = metadata.TenantId ?? message.TenantId;
            var companyId = metadata.CompanyId ?? message.CompanyId;

            var properties = new BasicProperties
            {
                DeliveryMode = DeliveryModes.Persistent,
                MessageId = messageId,
                Type = message.MessageType,
                CorrelationId = correlationId,
                Headers = new Dictionary<string, object?>()
            };

            if (!string.IsNullOrEmpty(causationId))
            {
                properties.Headers["causation_id"] = causationId;
            }

            if (!string.IsNullOrEmpty(tenantId))
            {
                properties.Headers["tenant_id"] = tenantId;
            }

            if (!string.IsNullOrEmpty(companyId))
            {
                properties.Headers["company_id"] = companyId;
            }

            foreach (var header in metadata.Entries.Span)
            {
                properties.Headers[header.Key] = header.Value;
            }

            var messageType = message.MessageType ?? string.Empty;
            var exchange = context.ResolveDestination(tenantId, _exchangeName, messageType);

            await _channelGate.WaitAsync(context.CancellationToken).ConfigureAwait(false);
            lockAcquired = true;

            _activeMessageId = messageId;
            _returnedError = null;

            await _channel.BasicPublishAsync(
                exchange: exchange,
                routingKey: messageType,
                mandatory: true,
                basicProperties: properties,
                body: message.Payload,
                cancellationToken: context.CancellationToken).ConfigureAwait(false);

            var returnedError = _returnedError;
            _activeMessageId = null;
            _returnedError = null;

            if (returnedError is not null)
            {
                return DispatchResult.FailFatal(returnedError);
            }

            return DispatchResult.Ok();
        }
        catch (OperationCanceledException ex) when (context.CancellationToken.IsCancellationRequested)
        {
            return DispatchResult.FailAndRetry(ex, incrementRetryCount: false);
        }
        catch (PublishReturnException ex)
        {
            return DispatchResult.FailFatal(ex);
        }
        catch (AlreadyClosedException ex) when (IsFatalAmqpReplyCode(ex.ShutdownReason?.ReplyCode))
        {
            return DispatchResult.FailFatal(ex);
        }
        catch (OperationInterruptedException ex) when (IsFatalAmqpReplyCode(ex.ShutdownReason?.ReplyCode))
        {
            return DispatchResult.FailFatal(ex);
        }
        catch (AuthenticationFailureException ex)
        {
            return DispatchResult.FailFatal(ex);
        }
        catch (WireFormattingException ex)
        {
            return DispatchResult.FailFatal(ex);
        }
        catch (Exception ex)
        {
            return DispatchResult.FailAndRetry(ex);
        }
        finally
        {
            if (lockAcquired)
            {
                _activeMessageId = null;
                _returnedError = null;
                _channelGate.Release();
            }
        }
    }

    /// <summary>
    /// Unsubscribes from channel return notifications and releases the internal channel synchronization semaphore.
    /// </summary>
    /// <remarks>
    /// Calling this method multiple times is safe and idempotent; the underlying <see cref="IChannel"/> is owned by the caller.
    /// </remarks>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _channel.BasicReturnAsync -= OnBasicReturnAsync;
            _channelGate.Dispose();
        }
    }

    private static bool IsFatalAmqpReplyCode(ushort? replyCode) =>
        replyCode is 312 or 313 or 403 or 404 or 405 or 406 or 503 or 504;

    private Task OnBasicReturnAsync(object sender, BasicReturnEventArgs args)
    {
        var activeId = _activeMessageId;
        var returnedId = args.BasicProperties?.MessageId;
        if (activeId is not null && (returnedId is null || string.Equals(activeId, returnedId, StringComparison.Ordinal)))
        {
            _returnedError = new InvalidOperationException(
                $"RabbitMQ returned unroutable mandatory message '{activeId}' from exchange '{args.Exchange}' with routing key '{args.RoutingKey}' ({args.ReplyCode}: {args.ReplyText}).");
        }

        return Task.CompletedTask;
    }
}
