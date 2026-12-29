// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Diagnostics;
using EricksonLopez.Outbox.Serialization;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Outbox.Persistence;

/// <summary>
/// Provides a scoped pre-commit outbox collector and flusher that stages strongly-typed integration messages in memory
/// without reflection and persists them atomically inside the active <see cref="DbTransaction"/> prior to <c>CommitAsync</c>.
/// </summary>
public sealed class ScopedOutboxCollector : IOutboxCollector, IOutboxPreCommitFlusher
{
    private readonly List<OutboxMessage> _staged = new(8);
    private readonly IOutboxRepository _repository;
    private readonly DefaultOutbox _outbox;
    private readonly IOptions<OutboxRuntimeOptions> _options;
    private readonly OutboxMetrics _metrics;

    /// <summary>
    /// Initializes a new instance of the <see cref="ScopedOutboxCollector"/> class.
    /// </summary>
    /// <param name="repository">The outbox persistence repository.</param>
    /// <param name="serializer">The payload serializer.</param>
    /// <param name="typeResolver">The message type alias resolver.</param>
    /// <param name="options">The runtime configuration options.</param>
    /// <param name="metrics">The outbox telemetry metrics tracker.</param>
    /// <param name="timeProvider">An optional virtualizable time provider.</param>
    /// <exception cref="ArgumentNullException">Any of <paramref name="repository"/>, <paramref name="serializer"/>, <paramref name="typeResolver"/>, <paramref name="options"/>, or <paramref name="metrics"/> is <see langword="null"/>.</exception>
    public ScopedOutboxCollector(
        IOutboxRepository repository,
        IOutboxSerializer serializer,
        IOutboxMessageTypeResolver typeResolver,
        IOptions<OutboxRuntimeOptions> options,
        OutboxMetrics metrics,
        TimeProvider? timeProvider = null)
    {
        _repository = repository ?? throw new ArgumentNullException(nameof(repository));
        _options = options ?? throw new ArgumentNullException(nameof(options));
        _metrics = metrics ?? throw new ArgumentNullException(nameof(metrics));
        _outbox = new DefaultOutbox(
            repository,
            serializer ?? throw new ArgumentNullException(nameof(serializer)),
            typeResolver ?? throw new ArgumentNullException(nameof(typeResolver)),
            _options,
            metrics,
            timeProvider);
    }

    /// <inheritdoc/>
    public int PendingCount => _staged.Count;

    /// <inheritdoc/>
    public void Enqueue<TMessage>(
        TMessage message,
        OutboxMessageMetadata metadata = default,
        DateTimeOffset? deliverAt = null) where TMessage : notnull
    {
        ArgumentNullException.ThrowIfNull(message);
        var built = _outbox.CreateStagedMessage(message, metadata, deliverAt);
        _staged.Add(built);
    }

    /// <inheritdoc/>
    public void Clear() => _staged.Clear();

    /// <inheritdoc/>
    public ValueTask<int> FlushBeforeCommitAsync(
        DbConnection connection,
        DbTransaction transaction,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);

        return FlushBeforeCommitAsync(new OutboxTransactionContext(connection, transaction), cancellationToken);
    }

    /// <inheritdoc/>
    public async ValueTask<int> FlushBeforeCommitAsync(
        IOutboxTransactionContext transaction,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        if (transaction.Connection is null || transaction.Transaction is null)
        {
            throw new InvalidOperationException(
                "Pre-commit outbox persistence requires an active uncommitted database connection and transaction.");
        }

        int count = _staged.Count;
        if (count == 0)
        {
            return 0;
        }

        var snapshot = _staged.ToArray();
        var sw = System.Diagnostics.Stopwatch.GetTimestamp();
        await _repository.InsertBatchAsync(snapshot.AsMemory(), transaction, cancellationToken).ConfigureAwait(false);
        _staged.Clear();

        _metrics.RecordStoreDuration(
            System.Diagnostics.Stopwatch.GetElapsedTime(sw).TotalSeconds,
            "precommit_batch",
            _options.Value.IncludeMessageTypeTag);

        return count;
    }
}
