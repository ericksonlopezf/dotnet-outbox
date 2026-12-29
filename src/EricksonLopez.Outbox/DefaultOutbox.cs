// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
using System.Diagnostics;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Diagnostics;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Serialization;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Outbox;

/// <summary>
/// Provides the default implementation of the <see cref="IOutbox"/> interface.
/// </summary>
/// <remarks>
/// Coordinates the serialization, type resolution, and database persistence of outbox messages.
/// It is designed for maximum throughput and zero-allocation on the hot path.
/// </remarks>
public sealed class DefaultOutbox : IOutbox
{
    private readonly IOutboxRepository _repository;
    private readonly IOutboxSerializer _serializer;
    private readonly IOutboxMessageTypeResolver _typeResolver;
    private readonly IOptions<OutboxRuntimeOptions> _options;
    private readonly OutboxMetrics _metrics;
    private readonly TimeProvider _timeProvider;

    private static readonly ReadOnlyMemory<byte> EmptyJsonObjectBytes = "{}"u8.ToArray();

    [ThreadStatic]
    private static bool t_isSerializing;

    [ThreadStatic]
    private static ArrayPoolBufferWriter<byte>? t_payloadBufferWriter;

    [ThreadStatic]
    private static ArrayPoolBufferWriter<byte>? t_headerBufferWriter;

    [ThreadStatic]
    private static Utf8JsonWriter? t_headersJsonWriter;

    /// <summary>
    /// Initializes a new instance of the <see cref="DefaultOutbox"/> class.
    /// </summary>
    /// <param name="repository">The repository used to persist outbox messages.</param>
    /// <param name="serializer">The serializer that converts message payloads to byte arrays.</param>
    /// <param name="typeResolver">The resolver used to map message types to their string aliases.</param>
    /// <param name="options">The configuration options for the outbox runtime.</param>
    /// <param name="metrics">The telemetry metrics tracker.</param>
    /// <param name="timeProvider">The optional time provider for timestamping and deadline calculations.</param>
    /// <exception cref="ArgumentNullException">Any of the required dependencies (<paramref name="repository"/>, <paramref name="serializer"/>, <paramref name="typeResolver"/>, <paramref name="options"/>, or <paramref name="metrics"/>) is <see langword="null"/>.</exception>
    public DefaultOutbox(
        IOutboxRepository repository,
        IOutboxSerializer serializer,
        IOutboxMessageTypeResolver typeResolver,
        IOptions<OutboxRuntimeOptions> options,
        OutboxMetrics metrics,
        TimeProvider? timeProvider = null)
    {
        _repository = repository ?? throw new ArgumentNullException(nameof(repository));
        _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        _typeResolver = typeResolver ?? throw new ArgumentNullException(nameof(typeResolver));
        _options = options ?? throw new ArgumentNullException(nameof(options));
        _metrics = metrics ?? throw new ArgumentNullException(nameof(metrics));
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    internal TimeProvider TimeProvider => _timeProvider;

    /// <inheritdoc/>
    public ValueTask StoreAsync<TMessage>(
        TMessage message,
        IOutboxTransactionContext transaction,
        CancellationToken cancellationToken = default) where TMessage : notnull
    {
        var metadata = new OutboxMessageMetadata(
            correlationId: null,
            causationId: null,
            messageType: null); // Will be resolved in BuildOutboxMessage

        return StoreAsync(message, transaction, metadata, deliverAt: null, cancellationToken);
    }

    /// <inheritdoc/>
    public async ValueTask StoreAsync<TMessage>(
        ReadOnlyMemory<TMessage> messages,
        IOutboxTransactionContext transaction,
        CancellationToken cancellationToken = default) where TMessage : notnull
    {
        ArgumentNullException.ThrowIfNull(transaction);

        if (messages.IsEmpty)
            return;

        var span = messages.Span;
        var outboxMessages = ArrayPool<OutboxMessage>.Shared.Rent(span.Length);

        try
        {
            var metadata = new OutboxMessageMetadata(correlationId: null, causationId: null, messageType: null);
            for (int i = 0; i < span.Length; i++)
            {
                outboxMessages[i] = BuildOutboxMessage(span[i], metadata, deliverAt: null);
            }

            var slice = new ReadOnlyMemory<OutboxMessage>(outboxMessages, 0, span.Length);
            var sw = Stopwatch.GetTimestamp();
            await _repository.InsertBatchAsync(slice, transaction, cancellationToken);
            _metrics.RecordStoreDuration(
                Stopwatch.GetElapsedTime(sw).TotalSeconds,
                "batch",
                _options.Value.IncludeMessageTypeTag);
        }
        finally
        {
            ArrayPool<OutboxMessage>.Shared.Return(outboxMessages, clearArray: true);
        }
    }


    /// <inheritdoc/>
    public ValueTask StoreAsync<TMessage>(
        TMessage message,
        IOutboxTransactionContext transaction,
        OutboxMessageMetadata metadata,
        DateTimeOffset? deliverAt,
        CancellationToken cancellationToken = default) where TMessage : notnull
    {
        ArgumentNullException.ThrowIfNull(transaction);
        var outboxMessage = BuildOutboxMessage(message, metadata, deliverAt);

        var activity = OutboxActivitySource.Source.HasListeners()
            ? OutboxActivitySource.StartStoreActivity(
                outboxMessage.MessageType,
                outboxMessage.Id.ToString(),
                outboxMessage.CorrelationId)
            : null;

        var includeMessageTypeTag = _options.Value.IncludeMessageTypeTag;
        var sw = Stopwatch.GetTimestamp();
        ValueTask task;
        try
        {
            task = _repository.InsertAsync(outboxMessage, transaction, cancellationToken);
        }
        catch (Exception ex)
        {
            activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
            activity?.Dispose();
            throw;
        }

        if (!task.IsCompletedSuccessfully)
        {
            return AwaitAndRecordAsync(task, activity, sw, outboxMessage.MessageType, includeMessageTypeTag);
        }

        activity?.Dispose();

        _metrics.RecordStoreDuration(
            Stopwatch.GetElapsedTime(sw).TotalSeconds,
            outboxMessage.MessageType,
            includeMessageTypeTag);
        return task;

        async ValueTask AwaitAndRecordAsync(ValueTask innerTask, Activity? act, long startTicks, string type, bool includeTag)
        {
            try
            {
                await innerTask;
                _metrics.RecordStoreDuration(
                    Stopwatch.GetElapsedTime(startTicks).TotalSeconds,
                    type,
                    includeTag);
            }
            catch (Exception ex)
            {
                act?.SetStatus(ActivityStatusCode.Error, ex.Message);
                throw;
            }
            finally
            {
                act?.Dispose();
            }
        }
    }

    /// <summary>
    /// Begins a fluent message-building chain for enriching a message before persisting it to the outbox.
    /// </summary>
    /// <typeparam name="TMessage">The type of the message being built.</typeparam>
    /// <param name="message">The initial message payload to begin enriching.</param>
    /// <returns>A fluent builder instance to configure transaction, delay, metadata, and headers.</returns>
    public OutboxMessageBuilder<TMessage> Publish<TMessage>(TMessage message) where TMessage : notnull
    {
        return new OutboxMessageBuilder<TMessage>(this, message, _timeProvider);
    }

    internal OutboxMessage CreateStagedMessage<TMessage>(
        TMessage message,
        OutboxMessageMetadata metadata,
        DateTimeOffset? deliverAt) where TMessage : notnull =>
        BuildOutboxMessage(message, metadata, deliverAt);


    private OutboxMessage BuildOutboxMessage<TMessage>(
        TMessage message,
        OutboxMessageMetadata metadata,
        DateTimeOffset? deliverAt) where TMessage : notnull
    {
        var now = _timeProvider.GetUtcNow();
        if (deliverAt.HasValue)
        {
            var maxAge = _options.Value.MaxMessageAge;
            var grace = maxAge > TimeSpan.FromHours(2)
                ? TimeSpan.FromHours(1)
                : TimeSpan.FromTicks(maxAge.Ticks / 10);
            var deadline = now.Add(maxAge - grace);

            if (deliverAt.Value >= deadline)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(deliverAt),
                    deliverAt.Value,
                    $"The scheduled deliver_at time ({deliverAt.Value:O}) is at or beyond the MaxMessageAge deadline " +
                    $"({deadline:O}). The message would be stored but silently excluded from polling and never delivered. " +
                    $"To schedule this far ahead, increase OutboxRuntimeOptions.MaxMessageAge (currently {maxAge}).");
            }
        }

        string messageTypeAlias;
        if (!string.IsNullOrEmpty(metadata.MessageType))
        {
            messageTypeAlias = metadata.MessageType;
        }
        else if (_typeResolver.TryGetAlias(typeof(TMessage), out var resolvedAlias) && !string.IsNullOrEmpty(resolvedAlias))
        {
            messageTypeAlias = resolvedAlias;
        }
        else
        {
            if (_options.Value.ThrowOnUnregisteredType)
            {
                throw new OutboxTypeNotRegisteredException(typeof(TMessage));
            }

            try
            {
                messageTypeAlias = _typeResolver.GetAlias(typeof(TMessage));
            }
            catch (InvalidOperationException)
            {
                messageTypeAlias = typeof(TMessage).Name;
            }
        }

        bool isReentrant = t_isSerializing;
        if (!isReentrant)
        {
            t_isSerializing = true;
        }

        byte[] payloadBytes;
        ReadOnlyMemory<byte> headersBytes = EmptyJsonObjectBytes;
        string? resolvedCompanyId;
        string? resolvedTenantId;

        try
        {
            var payloadWriter = isReentrant
                ? new ArrayPoolBufferWriter<byte>(1024)
                : (t_payloadBufferWriter ??= new ArrayPoolBufferWriter<byte>(1024));

            if (!isReentrant)
            {
                payloadWriter.Clear();
            }

            try
            {
                _serializer.Serialize(message, payloadWriter);

                if (payloadWriter.WrittenCount > _options.Value.MaxPayloadSizeInBytes)
                {
                    throw new OutboxPayloadTooLargeException(payloadWriter.WrittenCount, _options.Value.MaxPayloadSizeInBytes);
                }

                payloadBytes = payloadWriter.WrittenSpan.ToArray();
            }
            finally
            {
                if (isReentrant)
                {
                    payloadWriter.Dispose();
                }
                else if (payloadWriter.Capacity > 65536)
                {
                    payloadWriter.Dispose();
                    t_payloadBufferWriter = null;
                }
            }

            var currentActivity = Activity.Current;
            var baggage = currentActivity?.Baggage;
            string? traceParent = currentActivity?.Id;
            string? traceState = currentActivity?.TraceStateString;
            bool hasTrace = !string.IsNullOrEmpty(traceParent);

            bool hasBaggage = false;
            if (baggage != null)
            {
                using var enumerator = baggage.GetEnumerator();
                hasBaggage = enumerator.MoveNext();
            }

            resolvedCompanyId = metadata.CompanyId
                ?? metadata.GetValue("x-company-id")
                ?? metadata.GetValue("company-id")
                ?? metadata.GetValue("companyid")
                ?? metadata.GetValue("app.current_company_id");

            resolvedTenantId = metadata.TenantId
                ?? metadata.GetValue("x-tenant-id")
                ?? metadata.GetValue("tenant-id")
                ?? resolvedCompanyId;

            bool hasExplicitTenantHeader = !string.IsNullOrWhiteSpace(metadata.TenantId)
                && metadata.GetValue("x-tenant-id") is null
                && metadata.GetValue("tenant-id") is null;
            bool hasExplicitCompanyHeader = !string.IsNullOrWhiteSpace(metadata.CompanyId)
                && metadata.GetValue("x-company-id") is null
                && metadata.GetValue("company-id") is null;

            if (!metadata.Entries.IsEmpty || hasBaggage || hasTrace || hasExplicitTenantHeader || hasExplicitCompanyHeader)
            {
                var headerWriter = isReentrant
                    ? new ArrayPoolBufferWriter<byte>(256)
                    : (t_headerBufferWriter ??= new ArrayPoolBufferWriter<byte>(256));

                if (!isReentrant)
                {
                    headerWriter.Clear();
                }

                Utf8JsonWriter? reentrantJsonWriter = null;
                try
                {
                    Utf8JsonWriter jsonWriter;
                    if (isReentrant)
                    {
                        reentrantJsonWriter = jsonWriter = new Utf8JsonWriter(headerWriter);
                    }
                    else
                    {
                        jsonWriter = t_headersJsonWriter ??= new Utf8JsonWriter(headerWriter);
                        jsonWriter.Reset(headerWriter);
                    }

                    jsonWriter.WriteStartObject();

                    var entriesSpan = metadata.Entries.Span;
                    for (int i = 0; i < entriesSpan.Length; i++)
                    {
                        var entry = entriesSpan[i];
                        jsonWriter.WriteString(entry.Key, entry.Value);
                    }

                    if (hasExplicitTenantHeader)
                    {
                        jsonWriter.WriteString("x-tenant-id", metadata.TenantId);
                    }

                    if (hasExplicitCompanyHeader)
                    {
                        jsonWriter.WriteString("x-company-id", metadata.CompanyId);
                    }

                    if (hasTrace)
                    {
                        if (metadata.GetValue("traceparent") == null)
                        {
                            jsonWriter.WriteString("traceparent", traceParent);
                        }

                        if (!string.IsNullOrEmpty(traceState) && metadata.GetValue("tracestate") == null)
                        {
                            jsonWriter.WriteString("tracestate", traceState);
                        }
                    }

                    if (hasBaggage)
                    {
                        foreach (var b in baggage!)
                        {
                            if (b.Value != null && metadata.GetValue(b.Key) == null)
                            {
                                jsonWriter.WriteString(b.Key, b.Value);
                            }
                        }
                    }

                    jsonWriter.WriteEndObject();
                    jsonWriter.Flush();

                    headersBytes = headerWriter.WrittenSpan.ToArray();
                    if (headersBytes.Length > _options.Value.MaxHeaderSizeInBytes)
                    {
                        throw new OutboxHeadersTooLargeException(headersBytes.Length, _options.Value.MaxHeaderSizeInBytes);
                    }
                }
                catch
                {
                    if (!isReentrant)
                    {
                        t_headersJsonWriter = null;
                        headerWriter.Dispose();
                        t_headerBufferWriter = null;
                    }

                    throw;
                }
                finally
                {
                    if (isReentrant)
                    {
                        reentrantJsonWriter?.Dispose();
                        headerWriter.Dispose();
                    }
                    else if (t_headerBufferWriter != null && headerWriter.Capacity > 65536)
                    {
                        t_headersJsonWriter = null;
                        headerWriter.Dispose();
                        t_headerBufferWriter = null;
                    }
                }
            }
        }
        finally
        {
            if (!isReentrant)
            {
                t_isSerializing = false;
            }
        }

        var id = Guid.CreateVersion7(now);

        return new OutboxMessage(
            Id: id,
            MessageType: messageTypeAlias,
            Payload: payloadBytes,
            CorrelationId: metadata.CorrelationId,
            CausationId: metadata.CausationId,
            Headers: headersBytes,
            CreatedAt: now,
            ProcessedAt: null,
            DeliverAt: deliverAt,
            Status: OutboxMessageStatus.Pending,
            RetryCount: 0,
            Error: null)
        {
            TenantId = resolvedTenantId,
            CompanyId = resolvedCompanyId
        };
    }
}





