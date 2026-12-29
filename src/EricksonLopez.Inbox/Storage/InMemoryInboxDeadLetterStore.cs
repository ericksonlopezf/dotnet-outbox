// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace EricksonLopez.Inbox.Storage;

/// <summary>
/// Provides a thread-safe in-memory implementation of <see cref="IInboxDeadLetterStore"/> for unit testing and local hosts.
/// </summary>
public sealed class InMemoryInboxDeadLetterStore : IInboxDeadLetterStore
{
    private readonly ConcurrentDictionary<Guid, InboxDeadLetterEntry> _dlq = new();
    private readonly ConcurrentQueue<InboxDeadLetterEntry> _replayed = new();

    /// <summary>Gets entries replayed since initialization (for test assertions).</summary>
    public IReadOnlyCollection<InboxDeadLetterEntry> ReplayedEntries => _replayed.ToArray();

    /// <inheritdoc />
    public ValueTask RecordDeadLetterAsync(InboxDeadLetterEntry entry, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(entry);
        cancellationToken.ThrowIfCancellationRequested();
        _dlq[entry.Id] = entry;
        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<InboxDeadLetterEntry>> GetDeadLettersAsync(
        int limit = 100,
        int offset = 0,
        string? messageType = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        int safeLimit = Math.Clamp(limit, 1, 1000);
        int safeOffset = Math.Max(0, offset);

        IEnumerable<InboxDeadLetterEntry> query = _dlq.Values;
        if (!string.IsNullOrWhiteSpace(messageType))
        {
            query = query.Where(e => string.Equals(e.MessageType, messageType.Trim(), StringComparison.Ordinal));
        }

        var items = query
            .OrderByDescending(e => e.FailedAt)
            .ThenBy(e => e.Id)
            .Skip(safeOffset)
            .Take(safeLimit)
            .ToArray();

        return ValueTask.FromResult<IReadOnlyList<InboxDeadLetterEntry>>(items);
    }

    /// <inheritdoc />
    public ValueTask<InboxDeadLetterEntry?> GetByIdAsync(Guid id, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult(_dlq.TryGetValue(id, out var entry) ? entry : null);
    }

    /// <inheritdoc />
    public ValueTask<bool> ReplayAsync(Guid id, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (_dlq.TryRemove(id, out var removed))
        {
            _replayed.Enqueue(removed);
            return ValueTask.FromResult(true);
        }

        return ValueTask.FromResult(false);
    }

    /// <inheritdoc />
    public ValueTask<int> ReplayBatchAsync(IReadOnlyCollection<Guid> ids, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(ids);
        cancellationToken.ThrowIfCancellationRequested();

        int count = 0;
        foreach (var id in ids)
        {
            if (_dlq.TryRemove(id, out var removed))
            {
                _replayed.Enqueue(removed);
                count++;
            }
        }

        return ValueTask.FromResult(count);
    }

    /// <inheritdoc />
    public ValueTask<int> PurgeAsync(
        DateTimeOffset? failedBefore = null,
        string? messageType = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        int deleted = 0;

        foreach (var kvp in _dlq)
        {
            if (failedBefore.HasValue && kvp.Value.FailedAt >= failedBefore.Value)
            {
                continue;
            }

            if (!string.IsNullOrWhiteSpace(messageType)
                && !string.Equals(kvp.Value.MessageType, messageType.Trim(), StringComparison.Ordinal))
            {
                continue;
            }

            if (_dlq.TryRemove(kvp.Key, out _))
            {
                deleted++;
            }
        }

        return ValueTask.FromResult(deleted);
    }

    /// <inheritdoc />
    public ValueTask<InboxDeadLetterMetrics> GetMetricsAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var snapshot = _dlq.Values.ToArray();
        DateTimeOffset? oldest = snapshot.Length == 0 ? null : snapshot.Min(x => x.FailedAt);
        var byType = snapshot
            .GroupBy(x => x.MessageType, StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => (long)g.Count(), StringComparer.Ordinal);

        return ValueTask.FromResult(new InboxDeadLetterMetrics(
            DeadLetterCount: snapshot.LongLength,
            PendingInboxCount: _replayed.Count,
            FailedInboxCount: 0L,
            OldestDeadLetterAt: oldest,
            DeadLettersByMessageType: byType));
    }
}
