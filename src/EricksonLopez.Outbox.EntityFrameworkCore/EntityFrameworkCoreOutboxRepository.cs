// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.EntityFrameworkCore.Entities;
using EricksonLopez.Outbox.Persistence;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Outbox.EntityFrameworkCore;

/// <summary>
/// Provides an Entity Framework Core implementation of <see cref="IOutboxRepository"/>.
/// Operates on a <typeparamref name="TDbContext"/> to participate directly in EF Core transactions.
/// </summary>
/// <typeparam name="TDbContext">The application's <see cref="DbContext"/> type that owns the outbox tables.</typeparam>
public class EntityFrameworkCoreOutboxRepository<TDbContext> : IOutboxRepository
    where TDbContext : DbContext
{
    private readonly IServiceProvider _serviceProvider;
    private readonly OutboxRuntimeOptions _options;
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Initializes a new instance of the <see cref="EntityFrameworkCoreOutboxRepository{TDbContext}"/> class.
    /// </summary>
    /// <param name="serviceProvider">The service provider used to resolve <typeparamref name="TDbContext"/> instances.</param>
    /// <param name="timeProvider">Optional time provider for timestamps and lease expiration calculations.</param>
    /// <exception cref="ArgumentNullException"><paramref name="serviceProvider"/> is <see langword="null"/>.</exception>
    public EntityFrameworkCoreOutboxRepository(IServiceProvider serviceProvider, TimeProvider? timeProvider = null)
        : this(serviceProvider, options: null, timeProvider)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="EntityFrameworkCoreOutboxRepository{TDbContext}"/> class.
    /// </summary>
    /// <param name="serviceProvider">The service provider used to resolve <typeparamref name="TDbContext"/> instances.</param>
    /// <param name="options">Optional runtime outbox configuration options.</param>
    /// <param name="timeProvider">Optional time provider for timestamps and lease expiration calculations.</param>
    /// <exception cref="ArgumentNullException"><paramref name="serviceProvider"/> is <see langword="null"/>.</exception>
    [ActivatorUtilitiesConstructor]
    public EntityFrameworkCoreOutboxRepository(
        IServiceProvider serviceProvider,
        IOptions<OutboxRuntimeOptions>? options,
        TimeProvider? timeProvider = null)
    {
        _serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        _options = options?.Value ?? new OutboxRuntimeOptions();
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc/>
    public async ValueTask InsertAsync(
        OutboxMessage record,
        IOutboxTransactionContext transaction,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(record);
        var (dbContext, flushImmediately) = await ResolveTransactionalDbContextAsync(transaction, cancellationToken).ConfigureAwait(false);
        var entity = OutboxMessageEntity.FromModel(record);
        dbContext.Set<OutboxMessageEntity>().Add(entity);
        if (flushImmediately)
        {
            await dbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc/>
    public async ValueTask InsertBatchAsync(
        ReadOnlyMemory<OutboxMessage> records,
        IOutboxTransactionContext transaction,
        CancellationToken cancellationToken = default)
    {
        var (dbContext, flushImmediately) = await ResolveTransactionalDbContextAsync(transaction, cancellationToken).ConfigureAwait(false);
        if (records.IsEmpty)
        {
            return;
        }

        var span = records.Span;
        var entities = new List<OutboxMessageEntity>(span.Length);
        for (int i = 0; i < span.Length; i++)
        {
            entities.Add(OutboxMessageEntity.FromModel(span[i]));
        }

        dbContext.Set<OutboxMessageEntity>().AddRange(entities);
        if (flushImmediately)
        {
            await dbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<OutboxMessage>> FetchPendingAsync(
        int batchSize,
        CancellationToken cancellationToken = default)
    {
        if (batchSize <= 0)
        {
            return Array.Empty<OutboxMessage>();
        }

        await using var scope = _serviceProvider.CreateAsyncScope();
        var dbContext = scope.ServiceProvider.GetRequiredService<TDbContext>();

        var now = _timeProvider.GetUtcNow();
        var minCreatedAt = now - _options.MaxMessageAge;
        List<OutboxMessageEntity> pending;

        if (IsSqliteProvider(dbContext))
        {
            var candidates = await dbContext.Set<OutboxMessageEntity>()
                .Where(m => m.State == 0 || m.State == 3)
                .ToListAsync(cancellationToken)
                .ConfigureAwait(false);

            pending = candidates
                .Where(m => m.CreatedAt >= minCreatedAt && (m.DeliverAt == null || m.DeliverAt <= now))
                .OrderBy(m => m.CreatedAt)
                .ThenBy(m => m.Id)
                .Take(batchSize)
                .ToList();
        }
        else
        {
            pending = await dbContext.Set<OutboxMessageEntity>()
                .Where(m => (m.State == 0 || m.State == 3) && m.CreatedAt >= minCreatedAt && (m.DeliverAt == null || m.DeliverAt <= now))
                .OrderBy(m => m.CreatedAt)
                .ThenBy(m => m.Id)
                .Take(batchSize)
                .ToListAsync(cancellationToken)
                .ConfigureAwait(false);
        }

        if (pending.Count == 0)
        {
            return Array.Empty<OutboxMessage>();
        }

        var claimedList = new List<OutboxMessage>(pending.Count);
        foreach (var msg in pending)
        {
            msg.State = 1;
            msg.UpdatedAt = now;
            msg.OwnerId = _options.InstanceId;
            msg.FencingToken++;
            claimedList.Add(msg.ToModel());
        }

        try
        {
            await dbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
            return claimedList;
        }
        catch (DbUpdateConcurrencyException)
        {
            return Array.Empty<OutboxMessage>();
        }
    }

    /// <inheritdoc/>
    public async ValueTask MarkAsDispatchedAsync(
        IReadOnlyList<OutboxMessage> messages,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        var tokenById = new Dictionary<Guid, long>(messages.Count);
        var idList = new List<Guid>(messages.Count);
        for (int i = 0; i < messages.Count; i++)
        {
            var m = messages[i];
            if (tokenById.TryAdd(m.Id, m.FencingToken))
            {
                idList.Add(m.Id);
            }
        }

        await using var scope = _serviceProvider.CreateAsyncScope();
        var dbContext = scope.ServiceProvider.GetRequiredService<TDbContext>();

        var now = _timeProvider.GetUtcNow();
        var ownerId = _options.InstanceId;
        var entities = await dbContext.Set<OutboxMessageEntity>()
            .Where(m => idList.Contains(m.Id) && m.State == 1 && (m.OwnerId == null || m.OwnerId == ownerId))
            .ToListAsync(cancellationToken)
            .ConfigureAwait(false);

        var fencedEntities = new List<OutboxMessageEntity>(entities.Count);
        foreach (var entity in entities)
        {
            if (tokenById.TryGetValue(entity.Id, out var expectedFence) &&
                (expectedFence == 0 || entity.FencingToken == expectedFence))
            {
                fencedEntities.Add(entity);
            }
        }

        if (fencedEntities.Count == 0)
        {
            return;
        }

        if (_options.DeleteOnDispatch)
        {
            dbContext.Set<OutboxMessageEntity>().RemoveRange(fencedEntities);
        }
        else
        {
            foreach (var msg in fencedEntities)
            {
                msg.State = 2;
                msg.ProcessedAt = now;
                msg.UpdatedAt = now;
                msg.OwnerId = null;
            }
        }

        try
        {
            await dbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (DbUpdateConcurrencyException)
        {
            // Stale lease fenced by concurrency token.
        }
    }

    /// <inheritdoc/>
    public async ValueTask MarkAsFailedAsync(
        IReadOnlyList<OutboxMessage> messages,
        string error,
        bool isDeadLetter = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        var tokenById = new Dictionary<Guid, long>(messages.Count);
        var idList = new List<Guid>(messages.Count);
        for (int i = 0; i < messages.Count; i++)
        {
            var m = messages[i];
            if (tokenById.TryAdd(m.Id, m.FencingToken))
            {
                idList.Add(m.Id);
            }
        }

        await using var scope = _serviceProvider.CreateAsyncScope();
        var dbContext = scope.ServiceProvider.GetRequiredService<TDbContext>();

        var now = _timeProvider.GetUtcNow();
        var ownerId = _options.InstanceId;
        var targetState = isDeadLetter ? 4 : 3;
        var entities = await dbContext.Set<OutboxMessageEntity>()
            .Where(m => idList.Contains(m.Id) && (m.OwnerId == null || m.OwnerId == ownerId))
            .ToListAsync(cancellationToken)
            .ConfigureAwait(false);

        int modified = 0;
        foreach (var msg in entities)
        {
            if (!tokenById.TryGetValue(msg.Id, out var expectedFence))
            {
                continue;
            }

            if (expectedFence > 0)
            {
                if (msg.State != 1 || msg.FencingToken != expectedFence)
                {
                    continue;
                }
            }
            else if (msg.State != 1 && msg.State != 3)
            {
                continue;
            }

            msg.State = targetState;
            msg.Error = error;
            msg.UpdatedAt = now;
            msg.OwnerId = null;
            msg.RetryCount++;
            modified++;

            if (!isDeadLetter)
            {
                double delaySeconds = Math.Min(
                    _options.MaxBackoffSeconds,
                    Math.Pow(2, Math.Min(msg.RetryCount, 11)) * 10.0);
                msg.DeliverAt = now.AddSeconds(delaySeconds);
            }
        }

        if (modified == 0)
        {
            return;
        }

        try
        {
            await dbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (DbUpdateConcurrencyException)
        {
            // Stale lease fenced by concurrency token.
        }
    }

    /// <inheritdoc/>
    public async ValueTask<int> RenewLeaseAsync(
        IReadOnlyList<OutboxMessage> messages,
        TimeSpan leaseExtension,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (leaseExtension <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(leaseExtension), leaseExtension, "Lease extension must be greater than TimeSpan.Zero.");
        }

        if (messages.Count == 0)
        {
            return 0;
        }

        var tokenById = new Dictionary<Guid, long>(messages.Count);
        var idList = new List<Guid>(messages.Count);
        for (int i = 0; i < messages.Count; i++)
        {
            var m = messages[i];
            if (tokenById.TryAdd(m.Id, m.FencingToken))
            {
                idList.Add(m.Id);
            }
        }

        await using var scope = _serviceProvider.CreateAsyncScope();
        var dbContext = scope.ServiceProvider.GetRequiredService<TDbContext>();

        var now = _timeProvider.GetUtcNow();
        var ownerId = _options.InstanceId;
        var entities = await dbContext.Set<OutboxMessageEntity>()
            .Where(m => idList.Contains(m.Id) && m.State == 1 && (m.OwnerId == null || m.OwnerId == ownerId))
            .ToListAsync(cancellationToken)
            .ConfigureAwait(false);

        int renewed = 0;
        foreach (var msg in entities)
        {
            if (!tokenById.TryGetValue(msg.Id, out var expectedFence) ||
                (expectedFence != 0 && msg.FencingToken != expectedFence))
            {
                continue;
            }

            msg.UpdatedAt = now;
            renewed++;
        }

        if (renewed == 0)
        {
            return 0;
        }

        try
        {
            await dbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
            return renewed;
        }
        catch (DbUpdateConcurrencyException)
        {
            return 0;
        }
    }

    /// <inheritdoc/>
    public async ValueTask ReleaseInFlightAsync(
        IReadOnlyList<OutboxMessage> messages,
        DateTimeOffset? deliverAt = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        var tokenById = new Dictionary<Guid, long>(messages.Count);
        var idList = new List<Guid>(messages.Count);
        for (int i = 0; i < messages.Count; i++)
        {
            var m = messages[i];
            if (tokenById.TryAdd(m.Id, m.FencingToken))
            {
                idList.Add(m.Id);
            }
        }

        await using var scope = _serviceProvider.CreateAsyncScope();
        var dbContext = scope.ServiceProvider.GetRequiredService<TDbContext>();

        var now = _timeProvider.GetUtcNow();
        var ownerId = _options.InstanceId;
        var entities = await dbContext.Set<OutboxMessageEntity>()
            .Where(m => idList.Contains(m.Id) && m.State == 1 && (m.OwnerId == null || m.OwnerId == ownerId))
            .ToListAsync(cancellationToken)
            .ConfigureAwait(false);

        int modified = 0;
        foreach (var msg in entities)
        {
            if (!tokenById.TryGetValue(msg.Id, out var expectedFence) ||
                (expectedFence != 0 && msg.FencingToken != expectedFence))
            {
                continue;
            }

            msg.State = 0;
            msg.UpdatedAt = now;
            msg.OwnerId = null;
            if (deliverAt.HasValue)
            {
                msg.DeliverAt = deliverAt.Value;
            }

            modified++;
        }

        if (modified == 0)
        {
            return;
        }

        try
        {
            await dbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (DbUpdateConcurrencyException)
        {
            // Stale lease fenced by concurrency token.
        }
    }

    /// <inheritdoc/>
    public async ValueTask<int> ReclaimStaleMessagesAsync(
        TimeSpan staleTimeout,
        CancellationToken cancellationToken = default)
    {
        await using var scope = _serviceProvider.CreateAsyncScope();
        var dbContext = scope.ServiceProvider.GetRequiredService<TDbContext>();

        var now = _timeProvider.GetUtcNow();
        var threshold = now.Subtract(staleTimeout);
        int maxRetries = Math.Max(1, _options.MaxRetryCount);
        List<OutboxMessageEntity> staleMessages;

        if (IsSqliteProvider(dbContext))
        {
            var inFlight = await dbContext.Set<OutboxMessageEntity>()
                .Where(m => m.State == 1)
                .ToListAsync(cancellationToken)
                .ConfigureAwait(false);

            staleMessages = inFlight
                .Where(m => (m.UpdatedAt ?? m.CreatedAt) < threshold)
                .Take(_options.ReclaimBatchLimit > 0 ? _options.ReclaimBatchLimit : 1000)
                .ToList();
        }
        else
        {
            staleMessages = await dbContext.Set<OutboxMessageEntity>()
                .Where(m => m.State == 1 && ((m.UpdatedAt != null && m.UpdatedAt < threshold) || (m.UpdatedAt == null && m.CreatedAt < threshold)))
                .Take(_options.ReclaimBatchLimit > 0 ? _options.ReclaimBatchLimit : 1000)
                .ToListAsync(cancellationToken)
                .ConfigureAwait(false);
        }

        if (staleMessages.Count == 0)
        {
            return 0;
        }

        foreach (var msg in staleMessages)
        {
            msg.RetryCount++;
            msg.UpdatedAt = now;
            msg.OwnerId = null;
            if (msg.RetryCount >= maxRetries)
            {
                msg.State = 4;
                msg.Error = "Dead-lettered: Maximum retry limit exceeded during lease reclamation (poison message).";
            }
            else
            {
                msg.State = 0;
            }
        }

        try
        {
            await dbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
            return staleMessages.Count;
        }
        catch (DbUpdateConcurrencyException)
        {
            return 0;
        }
    }

    /// <inheritdoc/>
    public async ValueTask<long> GetPendingCountAsync(CancellationToken cancellationToken = default)
    {
        await using var scope = _serviceProvider.CreateAsyncScope();
        var dbContext = scope.ServiceProvider.GetRequiredService<TDbContext>();
        return await dbContext.Set<OutboxMessageEntity>()
            .CountAsync(m => m.State == 0 || m.State == 3, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<OutboxMessage?> GetMessageAsync(Guid id, CancellationToken cancellationToken = default)
    {
        await using var scope = _serviceProvider.CreateAsyncScope();
        var dbContext = scope.ServiceProvider.GetRequiredService<TDbContext>();
        var entity = await dbContext.Set<OutboxMessageEntity>()
            .AsNoTracking()
            .FirstOrDefaultAsync(m => m.Id == id, cancellationToken)
            .ConfigureAwait(false);
        return entity?.ToModel();
    }

    /// <inheritdoc/>
    public ValueTask<OutboxMessage?> GetMessageAsync(
        Guid id,
        DateTimeOffset? createdAtHint,
        CancellationToken cancellationToken = default) =>
        GetMessageAsync(id, cancellationToken);

    /// <inheritdoc/>
    public async ValueTask<int> PurgeDispatchedMessagesAsync(
        DateTimeOffset cutoff,
        int batchSize = 1000,
        CancellationToken cancellationToken = default)
    {
        if (batchSize <= 0)
        {
            return 0;
        }

        await using var scope = _serviceProvider.CreateAsyncScope();
        var dbContext = scope.ServiceProvider.GetRequiredService<TDbContext>();
        List<OutboxMessageEntity> toPurge;

        if (IsSqliteProvider(dbContext))
        {
            var dispatched = await dbContext.Set<OutboxMessageEntity>()
                .Where(m => m.State == 2)
                .ToListAsync(cancellationToken)
                .ConfigureAwait(false);

            toPurge = dispatched
                .Where(m => m.ProcessedAt < cutoff || (m.ProcessedAt == null && m.CreatedAt < cutoff))
                .OrderBy(m => m.CreatedAt)
                .Take(batchSize)
                .ToList();
        }
        else
        {
            toPurge = await dbContext.Set<OutboxMessageEntity>()
                .Where(m => m.State == 2 && (m.ProcessedAt < cutoff || (m.ProcessedAt == null && m.CreatedAt < cutoff)))
                .OrderBy(m => m.CreatedAt)
                .Take(batchSize)
                .ToListAsync(cancellationToken)
                .ConfigureAwait(false);
        }

        if (toPurge.Count == 0)
        {
            return 0;
        }

        dbContext.Set<OutboxMessageEntity>().RemoveRange(toPurge);
        await dbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
        return toPurge.Count;
    }

    private async ValueTask<(TDbContext DbContext, bool FlushImmediately)> ResolveTransactionalDbContextAsync(
        IOutboxTransactionContext? transaction,
        CancellationToken cancellationToken)
    {
        if (transaction is null)
        {
            return (_serviceProvider.GetRequiredService<TDbContext>(), false);
        }

        if (transaction.Transaction is null)
        {
            throw new InvalidOperationException("The supplied IOutboxTransactionContext does not contain an active transaction.");
        }

        if (transaction.Connection is TDbContext directDbContext)
        {
            return (directDbContext, false);
        }

        var scopedDbContext = _serviceProvider.GetRequiredService<TDbContext>();
        if (transaction is IRelationalOutboxTransactionContext relTx)
        {
            if (relTx.DbTransaction?.Connection is null)
            {
                throw new InvalidOperationException("The supplied relational DbTransaction is already completed or disconnected.");
            }

            if (scopedDbContext.Database.IsRelational())
            {
                var currentEfTx = scopedDbContext.Database.CurrentTransaction;
                if (currentEfTx is null)
                {
                    var dbConn = scopedDbContext.Database.GetDbConnection();
                    if (ReferenceEquals(dbConn, relTx.DbTransaction.Connection))
                    {
                        await scopedDbContext.Database.UseTransactionAsync(relTx.DbTransaction, cancellationToken).ConfigureAwait(false);
                        return (scopedDbContext, true);
                    }
                }
            }

            return (scopedDbContext, true);
        }

        if (transaction.Connection is DbContext)
        {
            return (scopedDbContext, false);
        }

        throw new InvalidOperationException(
            $"Incompatible transaction context '{transaction.GetType().Name}' supplied to EntityFrameworkCoreOutboxRepository.");
    }

    private static bool IsSqliteProvider(TDbContext dbContext) =>
        string.Equals(dbContext.Database.ProviderName, "Microsoft.EntityFrameworkCore.Sqlite", StringComparison.Ordinal);
}
