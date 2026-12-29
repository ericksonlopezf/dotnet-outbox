// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Persistence;

namespace EricksonLopez.Outbox;

/// <summary>
/// Provides a fluent API for enriching an outbox message with metadata, scheduling, and transaction details before storing it.
/// </summary>
/// <remarks>
/// Usage:
/// <code>
///   await outbox
///       .Publish(new OrderCreatedEvent(...))
///       .WithTransaction(tx)
///       .WithHeader("TenantId", "tenant-123")
///       .WithDelay(TimeSpan.FromSeconds(30))
///       .StoreAsync(ct);
/// </code>
/// <para>
/// Design note: <see cref="OutboxMessageBuilder{TMessage}"/> is intentionally <see langword="sealed"/> and is not backed by
/// a public interface to eliminate virtual dispatch in the fluent call chain, enforce construction invariants,
/// and preserve NativeAOT trimming visibility. For test doubles, use <c>InMemoryOutboxStore</c> or
/// <c>FakeOutboxDispatcher</c> from <c>EricksonLopez.Outbox.Testing</c>.
/// </para>
/// <para>
/// Scheduling (<c>deliver_at</c>) limit: when using <see cref="WithDelay"/> or <see cref="WithDeliverAt"/>, ensure the scheduled time
/// remains before the <see cref="OutboxRuntimeOptions.MaxMessageAge"/> deadline; otherwise,
/// <see cref="StoreAsync"/> throws <see cref="ArgumentOutOfRangeException"/> to prevent silent message expiration.
/// </para>
/// </remarks>
/// <typeparam name="TMessage">The type of the message being enriched.</typeparam>
public sealed class OutboxMessageBuilder<TMessage> : IDisposable where TMessage : notnull
{
    private int _disposed;
    private readonly IOutbox _outbox;
    private readonly TMessage _message;
    private readonly TimeProvider _timeProvider;
    private IOutboxTransactionContext? _transaction;
    private bool _hasTransaction;
    private DateTimeOffset? _deliverAt;
    private MetadataEntry[]? _headersArray;
    private int _headerCount;
    private string? _correlationId;
    private string? _causationId;
    private string? _tenantId;
    private string? _companyId;

    /// <summary>
    /// Initializes a new instance of the <see cref="OutboxMessageBuilder{TMessage}"/> class.
    /// </summary>
    /// <param name="outbox">The outbox instance to use for persistence.</param>
    /// <param name="message">The message payload to be enriched and stored.</param>
    /// <param name="timeProvider">Optional deterministic time provider.</param>
    internal OutboxMessageBuilder(IOutbox outbox, TMessage message, TimeProvider? timeProvider = null)
    {
        _outbox = outbox;
        _message = message;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _transaction = default;
        _hasTransaction = false;
        _deliverAt = null;
        _headersArray = null;
        _headerCount = 0;
        _correlationId = null;
        _causationId = null;
        _tenantId = null;
        _companyId = null;
    }

    /// <summary>
    /// Associates the specified database transaction with the outbox message to ensure atomic storage.
    /// </summary>
    /// <param name="transaction">The transaction context to use for the storage operation.</param>
    /// <returns>The current <see cref="OutboxMessageBuilder{TMessage}"/> instance for method chaining.</returns>
    public OutboxMessageBuilder<TMessage> WithTransaction(IOutboxTransactionContext transaction)
    {
        _transaction = transaction;
        _hasTransaction = true;
        return this;
    }

    /// <summary>
    /// Associates the active ambient transaction from <paramref name="accessor"/> with the outbox message, failing closed if no ambient transaction is active.
    /// </summary>
    /// <param name="accessor">The ambient transaction context accessor.</param>
    /// <returns>The current <see cref="OutboxMessageBuilder{TMessage}"/> instance for method chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="accessor"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException">No active ambient outbox transaction context is registered in the current execution flow.</exception>
    public OutboxMessageBuilder<TMessage> WithAmbientTransaction(IOutboxTransactionContextAccessor accessor)
    {
        ArgumentNullException.ThrowIfNull(accessor);
        var current = accessor.Current
            ?? throw new InvalidOperationException("No active ambient outbox transaction context is registered in the current execution flow.");
        return WithTransaction(current);
    }

    /// <summary>
    /// Schedules the message for dispatching after the specified time delay.
    /// </summary>
    /// <remarks>
    /// The message will remain invisible to the dispatcher until the current UTC time is greater than or equal to the scheduled time.
    /// If the resulting delivery timestamp reaches or exceeds the configured maximum message age, <c>StoreAsync</c> will throw an exception.
    /// </remarks>
    /// <param name="delay">The time interval to delay dispatching.</param>
    /// <returns>The current <see cref="OutboxMessageBuilder{TMessage}"/> instance for method chaining.</returns>
    public OutboxMessageBuilder<TMessage> WithDelay(TimeSpan delay)
    {
        _deliverAt = _timeProvider.GetUtcNow().Add(delay);
        return this;
    }

    /// <summary>
    /// Schedules the message for dispatching at the specified absolute timestamp.
    /// </summary>
    /// <remarks>
    /// The message will remain invisible to the dispatcher until the current UTC time is greater than or equal to the specified timestamp.
    /// If <paramref name="deliverAt"/> reaches or exceeds the configured maximum message age, <c>StoreAsync</c> will throw an exception.
    /// </remarks>
    /// <param name="deliverAt">The absolute UTC timestamp indicating when the message should become visible.</param>
    /// <returns>The current <see cref="OutboxMessageBuilder{TMessage}"/> instance for method chaining.</returns>
    public OutboxMessageBuilder<TMessage> WithDeliverAt(DateTimeOffset deliverAt)
    {
        _deliverAt = deliverAt;
        return this;
    }



    /// <summary>
    /// Adds a custom metadata header to the message that will be propagated to the message broker.
    /// </summary>
    /// <param name="key">The key identifying the header.</param>
    /// <param name="value">The value of the header.</param>
    /// <returns>The current <see cref="OutboxMessageBuilder{TMessage}"/> instance for method chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="key"/> or <paramref name="value"/> is <see langword="null"/>.</exception>
    /// <exception cref="ObjectDisposedException">The builder has already been disposed or stored.</exception>
    public OutboxMessageBuilder<TMessage> WithHeader(string key, string value)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(value);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        _headersArray ??= ArrayPool<MetadataEntry>.Shared.Rent(8);

        if (_headerCount >= _headersArray.Length)
        {
            var newArray = ArrayPool<MetadataEntry>.Shared.Rent(_headersArray.Length * 2);
            Array.Copy(_headersArray, newArray, _headerCount);
            ArrayPool<MetadataEntry>.Shared.Return(_headersArray, clearArray: true);
            _headersArray = newArray;
        }

        _headersArray[_headerCount++] = new MetadataEntry(key, value);
        return this;
    }

    /// <summary>
    /// Sets the correlation identifier for the message, used to trace related operations across systems.
    /// </summary>
    /// <param name="correlationId">The correlation identifier to assign.</param>
    /// <returns>The current <see cref="OutboxMessageBuilder{TMessage}"/> instance for method chaining.</returns>
    public OutboxMessageBuilder<TMessage> WithCorrelationId(string correlationId)
    {
        _correlationId = correlationId;
        return this;
    }

    /// <summary>
    /// Sets the causation identifier for the message, identifying the specific operation that triggered this message.
    /// </summary>
    /// <param name="causationId">The causation identifier to assign.</param>
    /// <returns>The current <see cref="OutboxMessageBuilder{TMessage}"/> instance for method chaining.</returns>
    public OutboxMessageBuilder<TMessage> WithCausationId(string causationId)
    {
        _causationId = causationId;
        return this;
    }

    /// <summary>
    /// Sets the tenant identifier for the message for multi-tenant sharding and routing.
    /// </summary>
    /// <param name="tenantId">The tenant identifier to assign.</param>
    /// <returns>The current <see cref="OutboxMessageBuilder{TMessage}"/> instance for method chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="tenantId"/> is <see langword="null"/>.</exception>
    /// <exception cref="ObjectDisposedException">The builder has already been disposed or stored.</exception>
    public OutboxMessageBuilder<TMessage> WithTenantId(string tenantId)
    {
        ArgumentNullException.ThrowIfNull(tenantId);
        _tenantId = tenantId;
        return WithHeader("x-tenant-id", tenantId);
    }

    /// <summary>
    /// Sets the holding company / organization unit identifier for 1:N multi-company Row-Level Security rehydration.
    /// </summary>
    /// <param name="companyId">The company identifier to assign.</param>
    /// <returns>The current <see cref="OutboxMessageBuilder{TMessage}"/> instance for method chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="companyId"/> is <see langword="null"/>.</exception>
    /// <exception cref="ObjectDisposedException">The builder has already been disposed or stored.</exception>
    public OutboxMessageBuilder<TMessage> WithCompanyId(string companyId)
    {
        ArgumentNullException.ThrowIfNull(companyId);
        _companyId = companyId;
        return WithHeader("x-company-id", companyId);
    }

    /// <summary>
    /// Disposes the builder, returning pooled resources if <see cref="StoreAsync"/> was not called.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Callers do not need to call <see cref="Dispose()"/> manually when calling <see cref="StoreAsync"/>,
    /// because both the fast path and metadata path return any pooled header arrays automatically.
    /// </para>
    /// </remarks>
    public void Dispose()
    {
        Interlocked.Exchange(ref _disposed, 1);

        var headers = Interlocked.Exchange(ref _headersArray, null);
        if (headers is not null)
        {
            ArrayPool<MetadataEntry>.Shared.Return(headers, clearArray: true);
        }
    }

    /// <summary>
    /// Persists the enriched message atomically within the configured transaction context.
    /// </summary>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) storage operation.</returns>
    /// <exception cref="ObjectDisposedException">The builder has already been disposed (for example, by a previous call to <see cref="StoreAsync"/> or <see cref="Dispose()"/>).</exception>
    /// <exception cref="InvalidOperationException">No transaction context was bound via <see cref="WithTransaction"/> or <see cref="WithAmbientTransaction"/> prior to calling <see cref="StoreAsync"/>.</exception>
    public ValueTask StoreAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Interlocked.Exchange(ref _disposed, 1) != 0, this);

        if (!_hasTransaction)
        {
            // -FIX: Dispose before throwing to return any pooled _headersArray back to ArrayPool.
            // Without this, a caller who added headers via WithHeader() but forgot to call
            // WithTransaction() would leak the rented array from ArrayPool.Shared.
            Dispose();
            throw new InvalidOperationException(
                "A transaction must be provided via WithTransaction() before calling StoreAsync().");
        }

        if (_correlationId is null && System.Diagnostics.Activity.Current != null)
        {
            _correlationId = System.Diagnostics.Activity.Current.TraceId.ToString();
            _causationId ??= System.Diagnostics.Activity.Current.SpanId.ToString();
        }

        if (_headerCount == 0 && _deliverAt is null && _correlationId is null && _causationId is null && _tenantId is null && _companyId is null)
        {
            Dispose();
            return _outbox.StoreAsync(_message, _transaction!, cancellationToken);
        }

        return StoreWithMetadataAsync(cancellationToken);
    }

    private async ValueTask StoreWithMetadataAsync(CancellationToken cancellationToken)
    {
        try
        {
            // Pass ReadOnlyMemory directly instead of allocating a new array.
            // The pooled _headersArray is sliced to exact count — zero intermediate allocation.
            ReadOnlyMemory<MetadataEntry> entriesMemory = default;
            if (_headersArray is not null)
            {
                entriesMemory = new ReadOnlyMemory<MetadataEntry>(_headersArray, 0, _headerCount);
            }

            var metadata = new OutboxMessageMetadata(
                correlationId: _correlationId,
                causationId: _causationId,
                messageType: null,
                tenantId: _tenantId,
                companyId: _companyId,
                entries: entriesMemory);

            await _outbox.StoreAsync(
                _message,
                _transaction!,
                metadata,
                _deliverAt,
                cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            Dispose();
        }
    }
}




