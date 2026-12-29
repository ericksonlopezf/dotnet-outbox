// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Persistence;

namespace EricksonLopez.Outbox.Testing;

/// <summary>
/// Provides a thread-safe, lease-fenced in-memory implementation of <see cref="IOutboxRepository"/>.
/// </summary>
public sealed class InMemoryOutboxStoreRepository : IOutboxRepository
{
    private readonly TimeProvider _timeProvider;
    private readonly ConcurrentDictionary<Guid, OutboxMessage> _pending = new();
    private readonly ConcurrentDictionary<Guid, (OutboxMessage Message, DateTimeOffset FetchedAt, DateTimeOffset LockedUntil)> _inFlight = new();
    private readonly ConcurrentDictionary<Guid, OutboxMessage> _dispatched = new();
    private readonly ConcurrentDictionary<Guid, OutboxMessage> _failed = new();
    private readonly Lock _gate = new();
    private long _fencingCounter;

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryOutboxStoreRepository"/> class.
    /// </summary>
    /// <param name="timeProvider">Optional time provider for deterministic time manipulation in tests.</param>
    public InMemoryOutboxStoreRepository(TimeProvider? timeProvider = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc/>
    public ValueTask InsertAsync(
        OutboxMessage record,
        IOutboxTransactionContext transaction,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(record);
        _pending.TryAdd(record.Id, record);
        return ValueTask.CompletedTask;
    }

    /// <inheritdoc/>
    public ValueTask InsertBatchAsync(
        ReadOnlyMemory<OutboxMessage> records,
        IOutboxTransactionContext transaction,
        CancellationToken cancellationToken = default)
    {
        var span = records.Span;
        for (int i = 0; i < span.Length; i++)
        {
            _pending.TryAdd(span[i].Id, span[i]);
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc/>
    public ValueTask<IReadOnlyList<OutboxMessage>> FetchPendingAsync(
        int batchSize,
        CancellationToken cancellationToken = default)
    {
        var now = _timeProvider.GetUtcNow();
        var claimed = new List<OutboxMessage>(Math.Max(1, Math.Min(batchSize, 100)));

        lock (_gate)
        {
            var candidates = _pending.Values
                .Where(m => m.DeliverAt is null || m.DeliverAt.Value <= now)
                .OrderBy(m => m.CreatedAt)
                .ThenBy(m => m.Id)
                .Take(batchSize)
                .ToList();

            foreach (var m in candidates)
            {
                if (_pending.TryRemove(m.Id, out _))
                {
                    var nextFence = Interlocked.Increment(ref _fencingCounter);
                    var inFlightMsg = m with
                    {
                        Status = OutboxMessageStatus.InFlight,
                        FencingToken = nextFence,
                    };
                    _inFlight[m.Id] = (inFlightMsg, now, now.AddMinutes(5));
                    claimed.Add(inFlightMsg);
                }
            }
        }

        return new ValueTask<IReadOnlyList<OutboxMessage>>(claimed);
    }

    /// <inheritdoc/>
    public ValueTask MarkAsDispatchedAsync(
        IReadOnlyList<OutboxMessage> messages,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);

        lock (_gate)
        {
            foreach (var message in messages)
            {
                if (_inFlight.TryGetValue(message.Id, out var entry))
                {
                    if (message.FencingToken > 0 && entry.Message.FencingToken != message.FencingToken)
                    {
                        continue;
                    }

                    if (_inFlight.TryRemove(message.Id, out _))
                    {
                        _dispatched[message.Id] = entry.Message;
                    }
                }
                else if (message.FencingToken == 0 && _pending.TryRemove(message.Id, out var msg))
                {
                    _dispatched[message.Id] = msg;
                }
            }
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc/>
    public ValueTask MarkAsFailedAsync(
        IReadOnlyList<OutboxMessage> messages,
        string error,
        bool isDeadLetter = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);

        lock (_gate)
        {
            foreach (var message in messages)
            {
                OutboxMessage? targetMsg = null;
                if (_inFlight.TryGetValue(message.Id, out var entry))
                {
                    if (message.FencingToken > 0 && entry.Message.FencingToken != message.FencingToken)
                    {
                        continue;
                    }

                    if (_inFlight.TryRemove(message.Id, out _))
                    {
                        targetMsg = entry.Message;
                    }
                }
                else if (message.FencingToken == 0 && _pending.TryRemove(message.Id, out var msg))
                {
                    targetMsg = msg;
                }

                if (targetMsg is not null)
                {
                    var updated = targetMsg with
                    {
                        RetryCount = targetMsg.RetryCount + 1,
                        Error = error,
                        Status = isDeadLetter ? OutboxMessageStatus.DeadLettered : OutboxMessageStatus.Failed,
                    };

                    if (isDeadLetter)
                    {
                        _failed[message.Id] = updated;
                    }
                    else
                    {
                        _pending[message.Id] = updated;
                    }
                }
            }
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc/>
    public ValueTask<int> ReclaimStaleMessagesAsync(
        TimeSpan staleTimeout,
        CancellationToken cancellationToken = default)
    {
        var threshold = _timeProvider.GetUtcNow() - staleTimeout;
        int count = 0;

        lock (_gate)
        {
            foreach (var kvp in _inFlight.ToArray())
            {
                if (kvp.Value.FetchedAt < threshold)
                {
                    if (_inFlight.TryRemove(kvp.Key, out var entry))
                    {
                        var updated = entry.Message with { RetryCount = entry.Message.RetryCount + 1 };
                        if (updated.RetryCount >= 10)
                        {
                            var deadLettered = updated with
                            {
                                Status = OutboxMessageStatus.DeadLettered,
                                Error = "Dead-lettered: Maximum retry limit exceeded during lease reclamation (poison message).",
                            };
                            _failed[deadLettered.Id] = deadLettered;
                        }
                        else
                        {
                            var pending = updated with { Status = OutboxMessageStatus.Pending };
                            _pending[pending.Id] = pending;
                        }

                        count++;
                    }
                }
            }
        }

        return new ValueTask<int>(count);
    }

    /// <inheritdoc/>
    public ValueTask<int> RenewLeaseAsync(
        IReadOnlyList<OutboxMessage> messages,
        TimeSpan leaseExtension,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        var now = _timeProvider.GetUtcNow();
        int renewed = 0;

        lock (_gate)
        {
            foreach (var message in messages)
            {
                if (_inFlight.TryGetValue(message.Id, out var entry))
                {
                    if (message.FencingToken > 0 && entry.Message.FencingToken != message.FencingToken)
                    {
                        continue;
                    }

                    _inFlight[message.Id] = (entry.Message, now, now.Add(leaseExtension));
                    renewed++;
                }
            }
        }

        return new ValueTask<int>(renewed);
    }

    /// <inheritdoc/>
    public ValueTask ReleaseInFlightAsync(
        IReadOnlyList<OutboxMessage> messages,
        DateTimeOffset? deliverAt = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);

        lock (_gate)
        {
            foreach (var message in messages)
            {
                if (_inFlight.TryGetValue(message.Id, out var entry))
                {
                    if (message.FencingToken > 0 && entry.Message.FencingToken != message.FencingToken)
                    {
                        continue;
                    }

                    if (_inFlight.TryRemove(message.Id, out _))
                    {
                        var released = entry.Message with
                        {
                            Status = OutboxMessageStatus.Pending,
                            DeliverAt = deliverAt ?? entry.Message.DeliverAt,
                        };
                        _pending[released.Id] = released;
                    }
                }
            }
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc/>
    public ValueTask<long> GetPendingCountAsync(CancellationToken cancellationToken = default)
        => new(_pending.Count);

    /// <inheritdoc/>
    public ValueTask<OutboxMessage?> GetMessageAsync(Guid id, CancellationToken cancellationToken = default)
    {
        OutboxMessage? message = null;

        if (_pending.TryGetValue(id, out var pending))
        {
            message = pending;
        }
        else if (_inFlight.TryGetValue(id, out var inFlight))
        {
            message = inFlight.Message;
        }
        else if (_dispatched.TryGetValue(id, out var dispatched))
        {
            message = dispatched;
        }
        else if (_failed.TryGetValue(id, out var failed))
        {
            message = failed;
        }

        return new ValueTask<OutboxMessage?>(message);
    }

    /// <inheritdoc/>
    public ValueTask<OutboxMessage?> GetMessageAsync(
        Guid id,
        DateTimeOffset? createdAtHint,
        CancellationToken cancellationToken = default)
        => GetMessageAsync(id, cancellationToken);

    /// <inheritdoc/>
    public ValueTask<int> PurgeDispatchedMessagesAsync(
        DateTimeOffset cutoff,
        int batchSize = 1000,
        CancellationToken cancellationToken = default)
    {
        int count = 0;
        foreach (var kvp in _dispatched.ToArray())
        {
            var processedAt = kvp.Value.ProcessedAt ?? kvp.Value.CreatedAt;
            if (processedAt < cutoff && _dispatched.TryRemove(kvp.Key, out _))
            {
                count++;
                if (count >= batchSize)
                {
                    break;
                }
            }
        }

        return new ValueTask<int>(count);
    }

    /// <summary>
    /// Retrieves a list of all messages currently residing in the pending queue.
    /// </summary>
    /// <returns>A read-only list of pending outbox messages.</returns>
    public IReadOnlyList<OutboxMessage> GetPending() => _pending.Values.ToList();

    /// <summary>
    /// Retrieves a list of all messages that are currently in-flight.
    /// </summary>
    /// <returns>A read-only list of in-flight outbox messages.</returns>
    public IReadOnlyList<OutboxMessage> GetInFlight() => _inFlight.Values.Select(v => v.Message).ToList();

    /// <summary>
    /// Retrieves a list of all messages that have been marked as successfully dispatched.
    /// </summary>
    /// <returns>A read-only list of dispatched outbox messages.</returns>
    public IReadOnlyList<OutboxMessage> GetDispatched() => _dispatched.Values.ToList();

    /// <summary>
    /// Retrieves a list of all messages that have been permanently dead-lettered.
    /// </summary>
    /// <returns>A read-only list of dead-lettered outbox messages.</returns>
    public IReadOnlyList<OutboxMessage> GetFailed() => _failed.Values.ToList();

    /// <summary>
    /// Clears all state across pending, in-flight, dispatched, and dead-lettered collections.
    /// </summary>
    public void Reset()
    {
        lock (_gate)
        {
            _pending.Clear();
            _inFlight.Clear();
            _dispatched.Clear();
            _failed.Clear();
        }
    }
}
