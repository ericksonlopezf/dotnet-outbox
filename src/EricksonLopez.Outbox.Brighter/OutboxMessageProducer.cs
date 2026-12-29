// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Paramore.Brighter;

namespace EricksonLopez.Outbox.Brighter;

/// <summary>
/// Provides a message producer adapter for Paramore.Brighter that writes outgoing messages into <see cref="IOutbox"/>
/// while preserving Brighter topic routing, message identifiers, correlation metadata, partition keys, and header bag entries.
/// </summary>
public sealed class OutboxMessageProducer : IAmAMessageProducerAsync, IDisposable
{
    private static readonly ReadOnlyMemory<byte> EmptyJsonObjectBytes = "{}"u8.ToArray();

    private readonly IOutbox _outbox;
    private readonly IOutboxTransactionContextAccessor? _transactionAccessor;
    private readonly IOutboxRepository? _repository;
    private readonly TimeProvider _timeProvider;
    private readonly IOutboxTransactionContext? _transactionContext;
    private Publication _publication = new();

    /// <summary>
    /// Initializes a new instance of the <see cref="OutboxMessageProducer"/> class.
    /// </summary>
    /// <param name="outbox">The outbox instance.</param>
    /// <param name="transactionContext">The explicit active transaction context.</param>
    /// <exception cref="ArgumentNullException"><paramref name="outbox"/> is <see langword="null"/>.</exception>
    public OutboxMessageProducer(IOutbox outbox, IOutboxTransactionContext? transactionContext)
        : this(outbox, transactionAccessor: null, repository: null, timeProvider: null, transactionContext: transactionContext)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="OutboxMessageProducer"/> class.
    /// </summary>
    /// <param name="outbox">The outbox instance.</param>
    /// <param name="transactionAccessor">The optional ambient transaction context accessor.</param>
    /// <param name="repository">The optional outbox repository for direct raw-byte payload persistence without re-serialization.</param>
    /// <param name="timeProvider">The optional time provider used to compute delayed delivery timestamps.</param>
    /// <param name="transactionContext">The optional explicit active transaction context.</param>
    /// <exception cref="ArgumentNullException"><paramref name="outbox"/> is <see langword="null"/>.</exception>
    [ActivatorUtilitiesConstructor]
    public OutboxMessageProducer(
        IOutbox outbox,
        IOutboxTransactionContextAccessor? transactionAccessor = null,
        IOutboxRepository? repository = null,
        TimeProvider? timeProvider = null,
        IOutboxTransactionContext? transactionContext = null)
    {
        _outbox = outbox ?? throw new ArgumentNullException(nameof(outbox));
        _transactionAccessor = transactionAccessor;
        _repository = repository;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _transactionContext = transactionContext;
    }

    /// <inheritdoc/>
    public IRequestContext? RequestContext { get; set; }

    /// <inheritdoc/>
    public Publication Publication
    {
        get => _publication;
        set => _publication = value ?? throw new ArgumentNullException(nameof(value));
    }

    /// <inheritdoc/>
    public Activity? Span { get; set; }

    /// <inheritdoc/>
    public IAmAMessageScheduler? Scheduler { get; set; }

    /// <inheritdoc/>
    /// <exception cref="ArgumentNullException"><paramref name="message"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException">No active <see cref="IOutboxTransactionContext"/> is available.</exception>
    public Task SendAsync(Message message, CancellationToken cancellationToken = default) =>
        SendCoreAsync(message, delay: null, cancellationToken);

    /// <inheritdoc/>
    /// <exception cref="ArgumentNullException"><paramref name="message"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="delay"/> is negative.</exception>
    /// <exception cref="InvalidOperationException">No active <see cref="IOutboxTransactionContext"/> is available.</exception>
    public Task SendWithDelayAsync(Message message, TimeSpan? delay = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);

        if (delay.HasValue && delay.Value < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(delay), delay.Value, "Delay cannot be negative.");
        }

        return SendCoreAsync(message, delay, cancellationToken);
    }

    private async Task SendCoreAsync(Message message, TimeSpan? delay, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);

        var txContext = _transactionContext ?? _transactionAccessor?.Current
            ?? throw new InvalidOperationException(
                $"Cannot store Brighter message '{message.Id}' into the outbox because no active IOutboxTransactionContext is available.");

        var memory = message.Body?.Memory ?? ReadOnlyMemory<byte>.Empty;
        var body = memory.IsEmpty ? Array.Empty<byte>() : ExtractBytes(memory);
        var metadata = BuildBrighterMetadata(message, _publication);
        var now = _timeProvider.GetUtcNow();
        DateTimeOffset? deliverAt = delay.HasValue && delay.Value > TimeSpan.Zero
            ? now.Add(delay.Value)
            : null;

        if (_repository is not null)
        {
            var id = !Id.IsNullOrEmpty(message.Id) && Guid.TryParse(message.Id.Value, out var parsedId) && parsedId != Guid.Empty
                ? parsedId
                : CreateMessageGuid();

            var record = new OutboxMessage(
                Id: id,
                MessageType: metadata.MessageType ?? "brighter.message",
                Payload: body,
                CorrelationId: metadata.CorrelationId,
                CausationId: metadata.CausationId,
                Headers: SerializeHeadersToJson(metadata.Entries.Span),
                CreatedAt: now,
                ProcessedAt: null,
                DeliverAt: deliverAt,
                Status: OutboxMessageStatus.Pending,
                RetryCount: 0,
                Error: null)
            {
                TenantId = metadata.TenantId,
                CompanyId = metadata.CompanyId
            };

            await _repository.InsertAsync(record, txContext, cancellationToken).ConfigureAwait(false);
            return;
        }

        await _outbox.StoreAsync(body, txContext, metadata, deliverAt, cancellationToken).ConfigureAwait(false);
    }

    private static OutboxMessageMetadata BuildBrighterMetadata(Message message, Publication publication)
    {
        var header = message.Header;
        string topic = !RoutingKey.IsNullOrEmpty(header.Topic)
            ? header.Topic.Value
            : (!RoutingKey.IsNullOrEmpty(publication.Topic) ? publication.Topic!.Value : "brighter.message");

        string? correlationId = Id.IsNullOrEmpty(header.CorrelationId) ? null : header.CorrelationId.Value;
        string? tenantId = null;
        string? companyId = null;

        var entries = new List<MetadataEntry>(8)
        {
            new("brighter.topic", topic),
            new("brighter.message_type", header.MessageType.ToString())
        };

        if (!Id.IsNullOrEmpty(message.Id))
        {
            entries.Add(new MetadataEntry("brighter.message_id", message.Id.Value));
        }

        var contentTypeText = header.ContentType?.ToString();
        if (!string.IsNullOrEmpty(contentTypeText))
        {
            entries.Add(new MetadataEntry("content-type", contentTypeText));
        }

        if (!PartitionKey.IsNullOrEmpty(header.PartitionKey))
        {
            entries.Add(new MetadataEntry("partition-key", header.PartitionKey.Value));
        }

        if (!RoutingKey.IsNullOrEmpty(header.ReplyTo))
        {
            entries.Add(new MetadataEntry("reply-to", header.ReplyTo.Value));
        }

        if (header.Bag is { Count: > 0 } bag)
        {
            foreach (var kvp in bag)
            {
                if (!string.IsNullOrEmpty(kvp.Key) && kvp.Value is not null)
                {
                    var stringValue = Convert.ToString(kvp.Value, CultureInfo.InvariantCulture) ?? string.Empty;
                    entries.Add(new MetadataEntry(kvp.Key, stringValue));

                    if (tenantId is null && (string.Equals(kvp.Key, "x-tenant-id", StringComparison.OrdinalIgnoreCase)
                        || string.Equals(kvp.Key, "tenant-id", StringComparison.OrdinalIgnoreCase)))
                    {
                        tenantId = stringValue;
                    }
                    else if (companyId is null && (string.Equals(kvp.Key, "x-company-id", StringComparison.OrdinalIgnoreCase)
                        || string.Equals(kvp.Key, "company-id", StringComparison.OrdinalIgnoreCase)))
                    {
                        companyId = stringValue;
                    }
                }
            }
        }

        return new OutboxMessageMetadata(
            correlationId: correlationId,
            causationId: null,
            messageType: topic,
            tenantId: tenantId,
            companyId: companyId,
            entries: entries.ToArray());
    }

    private static ReadOnlyMemory<byte> SerializeHeadersToJson(ReadOnlySpan<MetadataEntry> entries)
    {
        if (entries.IsEmpty)
        {
            return EmptyJsonObjectBytes;
        }

        var buffer = new ArrayBufferWriter<byte>(256);
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            for (int i = 0; i < entries.Length; i++)
            {
                writer.WriteString(entries[i].Key, entries[i].Value);
            }

            writer.WriteEndObject();
        }

        return buffer.WrittenSpan.ToArray();
    }

    private static Guid CreateMessageGuid()
    {
        return Guid.CreateVersion7();
    }

    private static byte[] ExtractBytes(ReadOnlyMemory<byte> memory)
    {
        if (MemoryMarshal.TryGetArray(memory, out var segment) &&
            segment.Offset == 0 &&
            segment.Count == segment.Array!.Length)
        {
            return segment.Array;
        }

        return memory.ToArray();
    }

    /// <summary>
    /// Releases resources held by the producer (no-op; held dependencies are managed by dependency injection).
    /// </summary>
    public void Dispose()
    {
    }

    /// <summary>
    /// Asynchronously releases resources held by the producer (no-op; completes synchronously).
    /// </summary>
    /// <returns>A completed <see cref="ValueTask"/>.</returns>
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
