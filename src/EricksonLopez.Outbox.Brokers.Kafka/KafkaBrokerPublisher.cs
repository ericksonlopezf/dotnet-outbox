// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Text;
using System.Threading.Tasks;
using Confluent.Kafka;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Serialization;

namespace EricksonLopez.Outbox.Brokers.Kafka;

/// <summary>
/// Provides a broker publisher implementation that dispatches outbox messages to an Apache Kafka cluster.
/// </summary>
/// <remarks>
/// <para>
/// Durability and idempotency: configure the injected <see cref="IProducer{TKey,TValue}"/> with
/// <c>Acks = Acks.All</c> and <c>EnableIdempotence = true</c> to guarantee broker-side deduplication and durable ISR replication.
/// </para>
/// <para>
/// NativeAOT deployment: <c>Confluent.Kafka</c> loads unmanaged <c>librdkafka</c> shared libraries at runtime;
/// ensure <c>librdkafka</c> native binaries for the target RID are included in container images.
/// </para>
/// </remarks>
public sealed class KafkaBrokerPublisher : IBrokerPublisher, ITypedBrokerPublisher
{
    private readonly IProducer<byte[], byte[]> _producer;
    private readonly IOutboxSerializer _serializer;
    private readonly string _defaultTopic;

    /// <inheritdoc/>
    public string BrokerSystemName => "kafka";

    /// <summary>
    /// Initializes a new instance of the <see cref="KafkaBrokerPublisher"/> class.
    /// </summary>
    /// <param name="producer">The Kafka producer instance that sends messages.</param>
    /// <param name="serializer">The serializer that encodes the message payload.</param>
    /// <param name="defaultTopic">The default Kafka topic to which messages are published if not overridden by metadata.</param>
    /// <exception cref="ArgumentNullException"><paramref name="producer"/> or <paramref name="serializer"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="defaultTopic"/> is <see langword="null"/>, empty, or consists only of white-space characters.</exception>
    public KafkaBrokerPublisher(IProducer<byte[], byte[]> producer, IOutboxSerializer serializer, string defaultTopic)
    {
        _producer = producer ?? throw new ArgumentNullException(nameof(producer));
        _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        ArgumentException.ThrowIfNullOrWhiteSpace(defaultTopic);
        _defaultTopic = defaultTopic;
    }

    /// <inheritdoc/>
    public async ValueTask<DispatchResult> PublishAsync<T>(MessageEnvelope<T> message, DispatchContext context) where T : notnull
    {
        try
        {
            var headers = new Headers();

            if (!string.IsNullOrEmpty(message.Metadata.CorrelationId))
            {
                headers.Add("CorrelationId", Encoding.UTF8.GetBytes(message.Metadata.CorrelationId));
            }

            if (!string.IsNullOrEmpty(message.Metadata.CausationId))
            {
                headers.Add("CausationId", Encoding.UTF8.GetBytes(message.Metadata.CausationId));
            }

            if (!string.IsNullOrEmpty(message.Metadata.MessageType))
            {
                headers.Add("MessageType", Encoding.UTF8.GetBytes(message.Metadata.MessageType));
            }

            if (!string.IsNullOrEmpty(message.Metadata.TenantId))
            {
                headers.Add("TenantId", Encoding.UTF8.GetBytes(message.Metadata.TenantId));
            }

            if (!string.IsNullOrEmpty(message.Metadata.CompanyId))
            {
                headers.Add("CompanyId", Encoding.UTF8.GetBytes(message.Metadata.CompanyId));
            }

            foreach (var header in message.Metadata.Entries.Span)
            {
                headers.Add(header.Key, Encoding.UTF8.GetBytes(header.Value));
            }

            var partitionKeyString = NonEmpty(message.Metadata.GetValue("Kafka-Partition-Key"))
                ?? NonEmpty(message.Metadata.CorrelationId)
                ?? NonEmpty(message.Metadata.TenantId);

            var partitionKey = partitionKeyString is not null
                ? Encoding.UTF8.GetBytes(partitionKeyString)
                : Array.Empty<byte>();

            var payloadBytes = _serializer.Serialize(message.Payload).ToArray();

            var kafkaMessage = new Message<byte[], byte[]>
            {
                Key = partitionKey,
                Value = payloadBytes,
                Headers = headers
            };

            var baseTopic = NonEmpty(message.Metadata.GetValue("Kafka-Topic")) ?? _defaultTopic;
            var topic = context.ResolveDestination(
                NonEmpty(message.Metadata.TenantId),
                baseTopic,
                message.Metadata.MessageType ?? typeof(T).Name);

            await _producer.ProduceAsync(topic, kafkaMessage, context.CancellationToken).ConfigureAwait(false);

            return DispatchResult.Ok();
        }
        catch (OperationCanceledException ex) when (context.CancellationToken.IsCancellationRequested)
        {
            return DispatchResult.FailAndRetry(ex, incrementRetryCount: false);
        }
        catch (ProduceException<byte[], byte[]> ex)
        {
            return IsFatalKafkaError(ex.Error, context.Attempt)
                ? DispatchResult.FailFatal(ex)
                : DispatchResult.FailAndRetry(ex);
        }
        catch (Exception ex)
        {
            return DispatchResult.FailFatal(ex);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<DispatchResult>> PublishBatchAsync<T>(IReadOnlyList<MessageEnvelope<T>> messages, DispatchContext context) where T : notnull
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
        try
        {
            var baseTopic = NonEmpty(metadata.GetValue("Kafka-Topic")) ?? _defaultTopic;
            var messageType = message.MessageType ?? string.Empty;
            var correlationId = NonEmpty(metadata.CorrelationId) ?? NonEmpty(message.CorrelationId);
            var causationId = NonEmpty(metadata.CausationId) ?? NonEmpty(message.CausationId);
            var tenantId = NonEmpty(metadata.TenantId) ?? NonEmpty(message.TenantId);
            var companyId = NonEmpty(metadata.CompanyId) ?? NonEmpty(message.CompanyId);
            var topic = context.ResolveDestination(tenantId, baseTopic, messageType);

            var partitionKeyString = NonEmpty(metadata.GetValue("Kafka-Partition-Key"))
                ?? correlationId
                ?? tenantId
                ?? message.Id.ToString();

            var headers = new Headers
            {
                { "message_id", Encoding.UTF8.GetBytes(message.Id.ToString()) },
                { "message_type", Encoding.UTF8.GetBytes(messageType) }
            };

            if (correlationId is not null)
            {
                headers.Add("correlation_id", Encoding.UTF8.GetBytes(correlationId));
            }

            if (causationId is not null)
            {
                headers.Add("causation_id", Encoding.UTF8.GetBytes(causationId));
            }

            if (tenantId is not null)
            {
                headers.Add("tenant_id", Encoding.UTF8.GetBytes(tenantId));
            }

            if (companyId is not null)
            {
                headers.Add("company_id", Encoding.UTF8.GetBytes(companyId));
            }

            foreach (var header in metadata.Entries.Span)
            {
                headers.Add(header.Key, Encoding.UTF8.GetBytes(header.Value));
            }

            var kafkaMessage = new Message<byte[], byte[]>
            {
                Key = Encoding.UTF8.GetBytes(partitionKeyString),
                Value = message.Payload.ToArray(),
                Headers = headers
            };

            await _producer.ProduceAsync(topic, kafkaMessage, context.CancellationToken).ConfigureAwait(false);
            return DispatchResult.Ok();
        }
        catch (OperationCanceledException ex) when (context.CancellationToken.IsCancellationRequested)
        {
            return DispatchResult.FailAndRetry(ex, incrementRetryCount: false);
        }
        catch (ProduceException<byte[], byte[]> ex)
        {
            return IsFatalKafkaError(ex.Error, context.Attempt)
                ? DispatchResult.FailFatal(ex)
                : DispatchResult.FailAndRetry(ex);
        }
        catch (Exception ex)
        {
            return DispatchResult.FailFatal(ex);
        }
    }

    private static string? NonEmpty(string? value) =>
        string.IsNullOrEmpty(value) ? null : value;

    private static bool IsFatalKafkaError(Error error, int attempt) =>
        error.IsFatal ||
        (error.Code == ErrorCode.UnknownTopicOrPart && attempt >= 3) ||
        error.Code is
            ErrorCode.MsgSizeTooLarge or
            ErrorCode.RecordListTooLarge or
            ErrorCode.InvalidMsg or
            ErrorCode.InvalidMsgSize or
            ErrorCode.InvalidRecord or
            ErrorCode.TopicException or
            ErrorCode.Local_UnknownTopic or
            ErrorCode.Local_InvalidArg or
            ErrorCode.Local_Authentication or
            ErrorCode.Local_Fatal or
            ErrorCode.TopicAuthorizationFailed or
            ErrorCode.ClusterAuthorizationFailed or
            ErrorCode.GroupAuthorizationFailed or
            ErrorCode.TransactionalIdAuthorizationFailed or
            ErrorCode.DelegationTokenAuthorizationFailed or
            ErrorCode.SecurityDisabled or
            ErrorCode.SaslAuthenticationFailed or
            ErrorCode.UnsupportedSaslMechanism or
            ErrorCode.IllegalSaslState or
            ErrorCode.UnsupportedVersion;
}
