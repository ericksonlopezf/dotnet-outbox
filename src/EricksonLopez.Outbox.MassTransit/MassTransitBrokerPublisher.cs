// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Text.Unicode;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Serialization;
using MassTransit;
using Microsoft.Extensions.DependencyInjection;

namespace EricksonLopez.Outbox.MassTransit;

/// <summary>
/// Provides a broker publisher implementation that dispatches outbox messages to a message broker via MassTransit.
/// </summary>
/// <remarks>
/// Supports singleton registration with scoped <see cref="IPublishEndpoint"/> resolution via <see cref="IServiceScopeFactory"/>,
/// deterministic <see cref="OutboxMessage.Id"/> propagation for downstream deduplication, and strongly typed URN routing when
/// <see cref="IOutboxMessageTypeResolver"/> and <see cref="IOutboxSerializer"/> are registered.
/// </remarks>
public sealed class MassTransitBrokerPublisher : IBrokerPublisher
{
    private static readonly ConcurrentDictionary<Type, Func<IOutboxSerializer, ReadOnlyMemory<byte>, object?>> Deserializers = new();

    private readonly IPublishEndpoint? _publishEndpoint;
    private readonly IServiceScopeFactory? _scopeFactory;
    private readonly IOutboxMessageTypeResolver? _typeResolver;
    private readonly IOutboxSerializer? _serializer;

    /// <inheritdoc/>
    public string BrokerSystemName => "masstransit";

    /// <summary>
    /// Initializes a new instance of the <see cref="MassTransitBrokerPublisher"/> class with a direct <see cref="IPublishEndpoint"/>.
    /// </summary>
    /// <param name="publishEndpoint">The MassTransit endpoint that publishes messages.</param>
    /// <exception cref="ArgumentNullException"><paramref name="publishEndpoint"/> is <see langword="null"/>.</exception>
    public MassTransitBrokerPublisher(IPublishEndpoint publishEndpoint)
        : this(publishEndpoint, typeResolver: null, serializer: null)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="MassTransitBrokerPublisher"/> class with a direct <see cref="IPublishEndpoint"/>
    /// and optional type resolution services for typed URN publishing.
    /// </summary>
    /// <param name="publishEndpoint">The MassTransit endpoint that publishes messages.</param>
    /// <param name="typeResolver">The optional message type resolver used to resolve stored aliases to CLR types.</param>
    /// <param name="serializer">The optional serializer used to rehydrate typed CLR messages for MassTransit URN routing.</param>
    /// <exception cref="ArgumentNullException"><paramref name="publishEndpoint"/> is <see langword="null"/>.</exception>
    public MassTransitBrokerPublisher(
        IPublishEndpoint publishEndpoint,
        IOutboxMessageTypeResolver? typeResolver,
        IOutboxSerializer? serializer)
    {
        _publishEndpoint = publishEndpoint ?? throw new ArgumentNullException(nameof(publishEndpoint));
        _typeResolver = typeResolver;
        _serializer = serializer;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="MassTransitBrokerPublisher"/> class using <see cref="IServiceScopeFactory"/>
    /// so scoped <see cref="IPublishEndpoint"/> instances are resolved safely per publish call from a singleton <see cref="IBrokerPublisher"/>.
    /// </summary>
    /// <param name="scopeFactory">The service scope factory used to create a scope per publish operation.</param>
    /// <param name="typeResolver">The optional message type resolver used to resolve stored aliases to CLR types.</param>
    /// <param name="serializer">The optional serializer used to rehydrate typed CLR messages for MassTransit URN routing.</param>
    /// <exception cref="ArgumentNullException"><paramref name="scopeFactory"/> is <see langword="null"/>.</exception>
    [ActivatorUtilitiesConstructor]
    public MassTransitBrokerPublisher(
        IServiceScopeFactory scopeFactory,
        IOutboxMessageTypeResolver? typeResolver = null,
        IOutboxSerializer? serializer = null)
    {
        _scopeFactory = scopeFactory ?? throw new ArgumentNullException(nameof(scopeFactory));
        _typeResolver = typeResolver;
        _serializer = serializer;
    }

    private sealed class PublishContextConfigurator<TMessage> where TMessage : notnull
    {
        private readonly MessageEnvelope<TMessage> _message;

        public PublishContextConfigurator(MessageEnvelope<TMessage> message) => _message = message;

        public void Configure(PublishContext p)
        {
            if (Guid.TryParse(_message.Metadata.CorrelationId, out var correlationId))
            {
                p.CorrelationId = correlationId;
            }

            if (Guid.TryParse(_message.Metadata.CausationId, out var initiatorId))
            {
                p.InitiatorId = initiatorId;
            }

            if (!string.IsNullOrWhiteSpace(_message.Metadata.TenantId))
            {
                p.Headers.Set("x-tenant-id", _message.Metadata.TenantId);
            }

            if (!string.IsNullOrWhiteSpace(_message.Metadata.CompanyId))
            {
                p.Headers.Set("x-company-id", _message.Metadata.CompanyId);
            }

            foreach (var header in _message.Metadata.Entries.Span)
            {
                p.Headers.Set(header.Key, header.Value);
            }
        }
    }

    /// <summary>
    /// Publishes a strongly typed message envelope through MassTransit.
    /// </summary>
    /// <typeparam name="T">The message payload type.</typeparam>
    /// <param name="message">The strongly typed message envelope.</param>
    /// <param name="context">The dispatch context.</param>
    /// <returns>A <see cref="ValueTask{TResult}"/> representing the asynchronous publish operation. The result contains the <see cref="DispatchResult"/> describing the outcome of the publish attempt.</returns>
    public async ValueTask<DispatchResult> PublishAsync<T>(MessageEnvelope<T> message, DispatchContext context) where T : notnull
    {
        try
        {
            var configurator = new PublishContextConfigurator<T>(message);
            if (_publishEndpoint is not null)
            {
                await _publishEndpoint.Publish(message.Payload, configurator.Configure, context.CancellationToken).ConfigureAwait(false);
            }
            else
            {
                await using var scope = _scopeFactory!.CreateAsyncScope();
                var endpoint = scope.ServiceProvider.GetRequiredService<IPublishEndpoint>();
                await endpoint.Publish(message.Payload, configurator.Configure, context.CancellationToken).ConfigureAwait(false);
            }

            return DispatchResult.Ok();
        }
        catch (OperationCanceledException ex) when (context.CancellationToken.IsCancellationRequested)
        {
            return DispatchResult.FailAndRetry(ex, incrementRetryCount: false);
        }
        catch (Exception ex)
        {
            return DispatchResult.FailAndRetry(ex);
        }
    }

    /// <summary>
    /// Publishes a batch of strongly typed message envelopes sequentially through MassTransit.
    /// </summary>
    /// <typeparam name="T">The message payload type.</typeparam>
    /// <param name="messages">The batch of message envelopes.</param>
    /// <param name="context">The dispatch context.</param>
    /// <returns>A <see cref="ValueTask{TResult}"/> representing the asynchronous batch publish operation. The result contains a list of <see cref="DispatchResult"/> outcomes corresponding to each message.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="messages"/> is <see langword="null"/>.</exception>
    public async ValueTask<IReadOnlyList<DispatchResult>> PublishBatchAsync<T>(IReadOnlyList<MessageEnvelope<T>> messages, DispatchContext context) where T : notnull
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
        try
        {
            Action<PublishContext> configureContext = p => ConfigureRawPublishContext(p, message, metadata);

            object? typedPayload = null;
            Type? resolvedType = null;
            if (_typeResolver is not null && _serializer is not null)
            {
                resolvedType = _typeResolver.Resolve(message.MessageType);
                if (resolvedType is not null)
                {
                    typedPayload = DeserializeRuntimeType(_serializer, resolvedType, message.Payload);
                }
            }

            if (_publishEndpoint is not null)
            {
                await PublishToEndpointAsync(_publishEndpoint, message, typedPayload, resolvedType, configureContext, context.CancellationToken).ConfigureAwait(false);
            }
            else
            {
                await using var scope = _scopeFactory!.CreateAsyncScope();
                var endpoint = scope.ServiceProvider.GetRequiredService<IPublishEndpoint>();
                await PublishToEndpointAsync(endpoint, message, typedPayload, resolvedType, configureContext, context.CancellationToken).ConfigureAwait(false);
            }

            return DispatchResult.Ok();
        }
        catch (OperationCanceledException ex) when (context.CancellationToken.IsCancellationRequested)
        {
            return DispatchResult.FailAndRetry(ex, incrementRetryCount: false);
        }
        catch (JsonException ex)
        {
            return DispatchResult.FailFatal(ex);
        }
        catch (Exception ex)
        {
            return DispatchResult.FailAndRetry(ex);
        }
    }

    private static Task PublishToEndpointAsync(
        IPublishEndpoint endpoint,
        OutboxMessage message,
        object? typedPayload,
        Type? resolvedType,
        Action<PublishContext> configureContext,
        CancellationToken cancellationToken)
    {
        if (typedPayload is not null && resolvedType is not null)
        {
            return endpoint.Publish(typedPayload, resolvedType, configureContext, cancellationToken);
        }

        var span = message.Payload.Span;
        bool isValidUtf8 = Utf8.IsValid(span);
        var envelope = new Dictionary<string, object?>(isValidUtf8 ? 2 : 3)
        {
            ["payload"] = isValidUtf8 ? Encoding.UTF8.GetString(span) : Convert.ToBase64String(span),
            ["messageType"] = message.MessageType
        };

        if (!isValidUtf8)
        {
            envelope["payloadEncoding"] = "base64";
        }

        return endpoint.Publish((object)envelope, configureContext, cancellationToken);
    }

    private static void ConfigureRawPublishContext(
        PublishContext p,
        OutboxMessage message,
        OutboxMessageMetadata metadata)
    {
        p.MessageId = message.Id;

        var correlationStr = metadata.CorrelationId ?? message.CorrelationId;
        if (Guid.TryParse(correlationStr, out var corr))
        {
            p.CorrelationId = corr;
        }

        var causationStr = metadata.CausationId ?? message.CausationId;
        if (Guid.TryParse(causationStr, out var initiatorId))
        {
            p.InitiatorId = initiatorId;
        }

        p.Headers.Set("outbox.message_type", message.MessageType);

        var tenantId = metadata.TenantId ?? message.TenantId;
        if (!string.IsNullOrWhiteSpace(tenantId))
        {
            p.Headers.Set("x-tenant-id", tenantId);
        }

        var companyId = metadata.CompanyId ?? message.CompanyId;
        if (!string.IsNullOrWhiteSpace(companyId))
        {
            p.Headers.Set("x-company-id", companyId);
        }

        foreach (var header in metadata.Entries.Span)
        {
            p.Headers.Set(header.Key, header.Value);
        }
    }

    private static object? DeserializeRuntimeType(IOutboxSerializer serializer, Type clrType, ReadOnlyMemory<byte> payload)
    {
        var deserializer = Deserializers.GetOrAdd(clrType, static t =>
        {
            var method = typeof(MassTransitBrokerPublisher)
                .GetMethod(nameof(DeserializeTypedCore), BindingFlags.NonPublic | BindingFlags.Static)!
                .MakeGenericMethod(t);

            return method.CreateDelegate<Func<IOutboxSerializer, ReadOnlyMemory<byte>, object?>>();
        });

        return deserializer(serializer, payload);
    }

    private static object? DeserializeTypedCore<TMessage>(IOutboxSerializer serializer, ReadOnlyMemory<byte> payload) =>
        serializer.Deserialize<TMessage>(payload.Span);
}
