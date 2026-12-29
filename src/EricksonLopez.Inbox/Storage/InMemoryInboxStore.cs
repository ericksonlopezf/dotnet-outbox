// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox.Persistence;

namespace EricksonLopez.Inbox.Storage;

/// <summary>
/// Provides an in-memory, thread-safe atomic two-phase implementation of <see cref="IInboxStore"/> suited for testing and single-node workloads.
/// </summary>
public sealed class InMemoryInboxStore : IInboxStore
{
    private readonly Dictionary<(string MessageId, string ConsumerName), InboxEntry> _entries = new();
    private readonly Lock _sync = new();
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryInboxStore"/> class.
    /// </summary>
    /// <param name="timeProvider">Optional time provider for deterministic lease expiration testing.</param>
    public InMemoryInboxStore(TimeProvider? timeProvider = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Gets the count of active entries (both in-progress and completed) in the store.
    /// </summary>
    public int Count
    {
        get
        {
            lock (_sync)
            {
                return _entries.Count;
            }
        }
    }

    /// <summary>
    /// Gets the configured <see cref="TimeProvider"/> instance.
    /// </summary>
    public TimeProvider TimeProvider => _timeProvider;

    /// <inheritdoc/>
    public ValueTask<InboxClaimResult> TryClaimAsync(
        IInboxEntry entry,
        TimeSpan leaseDuration,
        IInboxTransactionContext? transaction = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(entry);
        ArgumentNullException.ThrowIfNull(entry.MessageId);
        ArgumentNullException.ThrowIfNull(entry.ConsumerName);

        if (leaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(leaseDuration), leaseDuration, "Lease duration must be strictly greater than TimeSpan.Zero.");
        }

        cancellationToken.ThrowIfCancellationRequested();

        var now = _timeProvider.GetUtcNow();
        var lockedUntil = now.Add(leaseDuration);
        var key = (entry.MessageId, entry.ConsumerName);

        lock (_sync)
        {
            if (_entries.TryGetValue(key, out var existing))
            {
                if (existing.Status == InboxEntryStatus.Completed)
                {
                    return ValueTask.FromResult(InboxClaimResult.AlreadyCompleted);
                }

                if (existing.LockedUntil.HasValue && existing.LockedUntil.Value > now)
                {
                    return ValueTask.FromResult(InboxClaimResult.AlreadyInProgress);
                }
            }

            _entries[key] = new InboxEntry(
                entry.MessageId,
                entry.ConsumerName,
                entry.ProcessedAt,
                InboxEntryStatus.InProgress,
                lockedUntil);

            return ValueTask.FromResult(InboxClaimResult.Claimed);
        }
    }

    /// <inheritdoc/>
    public ValueTask<bool> CompleteAsync(
        string messageId,
        string consumerName,
        IInboxTransactionContext? transaction = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messageId);
        ArgumentNullException.ThrowIfNull(consumerName);
        cancellationToken.ThrowIfCancellationRequested();

        var key = (messageId, consumerName);

        lock (_sync)
        {
            if (_entries.TryGetValue(key, out var existing) && existing.Status == InboxEntryStatus.InProgress)
            {
                _entries[key] = existing with
                {
                    Status = InboxEntryStatus.Completed,
                    LockedUntil = null
                };
                return ValueTask.FromResult(true);
            }

            return ValueTask.FromResult(false);
        }
    }

    /// <inheritdoc/>
    public ValueTask<bool> ReleaseAsync(
        string messageId,
        string consumerName,
        IInboxTransactionContext? transaction = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messageId);
        ArgumentNullException.ThrowIfNull(consumerName);
        cancellationToken.ThrowIfCancellationRequested();

        var key = (messageId, consumerName);

        lock (_sync)
        {
            if (_entries.TryGetValue(key, out var existing) && existing.Status == InboxEntryStatus.InProgress)
            {
                _entries.Remove(key);
                return ValueTask.FromResult(true);
            }

            return ValueTask.FromResult(false);
        }
    }

    /// <inheritdoc/>
    public ValueTask<bool> HasBeenProcessedAsync(
        string messageId,
        string consumerName,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messageId);
        ArgumentNullException.ThrowIfNull(consumerName);
        cancellationToken.ThrowIfCancellationRequested();

        lock (_sync)
        {
            var completed = _entries.TryGetValue((messageId, consumerName), out var existing)
                && existing.Status == InboxEntryStatus.Completed;
            return ValueTask.FromResult(completed);
        }
    }

    /// <inheritdoc/>
    public ValueTask<int> PurgeExpiredEntriesAsync(
        DateTimeOffset olderThan,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();

        lock (_sync)
        {
            var keysToRemove = new List<(string MessageId, string ConsumerName)>();

            foreach (var kvp in _entries)
            {
                if (kvp.Value.Status == InboxEntryStatus.Completed && kvp.Value.ProcessedAt < olderThan)
                {
                    keysToRemove.Add(kvp.Key);
                }
            }

            foreach (var key in keysToRemove)
            {
                _entries.Remove(key);
            }

            return ValueTask.FromResult(keysToRemove.Count);
        }
    }

    /// <summary>
    /// Clears all entries from the store.
    /// </summary>
    public void Clear()
    {
        lock (_sync)
        {
            _entries.Clear();
        }
    }
}
