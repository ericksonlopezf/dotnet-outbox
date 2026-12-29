// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox.Persistence;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;

namespace EricksonLopez.Inbox.EntityFrameworkCore;

/// <summary>
/// Provides an Entity Framework Core implementation of <see cref="IInboxStore"/> supporting atomic two-phase lease-fenced
/// consumer idempotency deduplication over <typeparamref name="TDbContext"/> with relational <see cref="DbTransaction"/> support.
/// </summary>
/// <typeparam name="TDbContext">The application <see cref="DbContext"/> type mapping <see cref="InboxEntryEntity"/>.</typeparam>
public sealed class EntityFrameworkCoreInboxStore<TDbContext> : IInboxStore
    where TDbContext : DbContext
{
    private const int PurgeBatchSize = 5000;

    private readonly IServiceProvider? _serviceProvider;
    private readonly TDbContext? _directDbContext;
    private readonly TimeProvider? _timeProvider;

    /// <summary>
    /// Initializes a new instance of the <see cref="EntityFrameworkCoreInboxStore{TDbContext}"/> class backed by scoped <typeparamref name="TDbContext"/> resolution.
    /// </summary>
    /// <param name="serviceProvider">The root or scoped service provider.</param>
    /// <param name="timeProvider">Optional time provider for lease expiration checks.</param>
    /// <exception cref="ArgumentNullException"><paramref name="serviceProvider"/> is <see langword="null"/>.</exception>
    [ActivatorUtilitiesConstructor]
    public EntityFrameworkCoreInboxStore(IServiceProvider serviceProvider, TimeProvider? timeProvider = null)
    {
        _serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        _timeProvider = timeProvider;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="EntityFrameworkCoreInboxStore{TDbContext}"/> class bound directly to an existing <typeparamref name="TDbContext"/> instance.
    /// </summary>
    /// <param name="dbContext">The <typeparamref name="TDbContext"/> instance.</param>
    /// <param name="timeProvider">Optional time provider for lease expiration checks.</param>
    /// <exception cref="ArgumentNullException"><paramref name="dbContext"/> is <see langword="null"/>.</exception>
    public EntityFrameworkCoreInboxStore(TDbContext dbContext, TimeProvider? timeProvider = null)
    {
        _directDbContext = dbContext ?? throw new ArgumentNullException(nameof(dbContext));
        _timeProvider = timeProvider;
    }

    /// <inheritdoc />
    public async ValueTask<InboxClaimResult> TryClaimAsync(
        IInboxEntry entry,
        TimeSpan leaseDuration,
        IInboxTransactionContext? transaction = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(entry);
        ArgumentException.ThrowIfNullOrWhiteSpace(entry.MessageId);
        ArgumentException.ThrowIfNullOrWhiteSpace(entry.ConsumerName);

        if (leaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(leaseDuration), leaseDuration, "Lease duration must be strictly greater than TimeSpan.Zero.");
        }

        var now = _timeProvider?.GetUtcNow() ?? entry.ProcessedAt;
        var lockedUntil = now.Add(leaseDuration);

        var (dbContext, scope) = await AcquireDbContextAsync(transaction, cancellationToken).ConfigureAwait(false);
        try
        {
            dbContext.ChangeTracker.Clear();

            var existing = await dbContext.Set<InboxEntryEntity>()
                .FirstOrDefaultAsync(
                    e => e.MessageId == entry.MessageId && e.ConsumerName == entry.ConsumerName,
                    cancellationToken)
                .ConfigureAwait(false);

            if (existing is null)
            {
                var entity = new InboxEntryEntity
                {
                    MessageId = entry.MessageId,
                    ConsumerName = entry.ConsumerName,
                    Status = InboxEntryStatus.InProgress,
                    LockedUntil = lockedUntil,
                    ProcessedAt = entry.ProcessedAt
                };

                dbContext.Set<InboxEntryEntity>().Add(entity);
                try
                {
                    await dbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
                    dbContext.ChangeTracker.Clear();
                    return InboxClaimResult.Claimed;
                }
                catch (DbUpdateException) when (transaction is null)
                {
                    dbContext.ChangeTracker.Clear();
                    return await ResolveConflictOutcomeAsync(dbContext, entry.MessageId, entry.ConsumerName, cancellationToken).ConfigureAwait(false);
                }
            }

            if (existing.Status == InboxEntryStatus.Completed)
            {
                dbContext.ChangeTracker.Clear();
                return InboxClaimResult.AlreadyCompleted;
            }

            if (existing.LockedUntil.HasValue && existing.LockedUntil.Value > now)
            {
                dbContext.ChangeTracker.Clear();
                return InboxClaimResult.AlreadyInProgress;
            }

            existing.Status = InboxEntryStatus.InProgress;
            existing.LockedUntil = lockedUntil;
            existing.ProcessedAt = entry.ProcessedAt;

            try
            {
                await dbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
                dbContext.ChangeTracker.Clear();
                return InboxClaimResult.Claimed;
            }
            catch (DbUpdateConcurrencyException)
            {
                dbContext.ChangeTracker.Clear();
                return await ResolveConflictOutcomeAsync(dbContext, entry.MessageId, entry.ConsumerName, cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            if (scope.HasValue)
            {
                await scope.Value.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> CompleteAsync(
        string messageId,
        string consumerName,
        IInboxTransactionContext? transaction = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerName);

        var (dbContext, scope) = await AcquireDbContextAsync(transaction, cancellationToken).ConfigureAwait(false);
        try
        {
            dbContext.ChangeTracker.Clear();

            var existing = await dbContext.Set<InboxEntryEntity>()
                .FirstOrDefaultAsync(
                    e => e.MessageId == messageId
                         && e.ConsumerName == consumerName
                         && e.Status == InboxEntryStatus.InProgress,
                    cancellationToken)
                .ConfigureAwait(false);

            if (existing is null)
            {
                return false;
            }

            existing.Status = InboxEntryStatus.Completed;
            existing.LockedUntil = null;

            try
            {
                await dbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
                dbContext.ChangeTracker.Clear();
                return true;
            }
            catch (DbUpdateConcurrencyException)
            {
                dbContext.ChangeTracker.Clear();
                return false;
            }
        }
        finally
        {
            if (scope.HasValue)
            {
                await scope.Value.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> ReleaseAsync(
        string messageId,
        string consumerName,
        IInboxTransactionContext? transaction = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerName);

        var (dbContext, scope) = await AcquireDbContextAsync(transaction, cancellationToken).ConfigureAwait(false);
        try
        {
            dbContext.ChangeTracker.Clear();

            var existing = await dbContext.Set<InboxEntryEntity>()
                .FirstOrDefaultAsync(
                    e => e.MessageId == messageId
                         && e.ConsumerName == consumerName
                         && e.Status == InboxEntryStatus.InProgress,
                    cancellationToken)
                .ConfigureAwait(false);

            if (existing is null)
            {
                return false;
            }

            dbContext.Set<InboxEntryEntity>().Remove(existing);

            try
            {
                await dbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
                dbContext.ChangeTracker.Clear();
                return true;
            }
            catch (DbUpdateConcurrencyException)
            {
                dbContext.ChangeTracker.Clear();
                return false;
            }
        }
        finally
        {
            if (scope.HasValue)
            {
                await scope.Value.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> HasBeenProcessedAsync(
        string messageId,
        string consumerName,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerName);

        var (dbContext, scope) = await AcquireDbContextAsync(transaction: null, cancellationToken).ConfigureAwait(false);
        try
        {
            return await dbContext.Set<InboxEntryEntity>()
                .AsNoTracking()
                .AnyAsync(
                    e => e.MessageId == messageId
                         && e.ConsumerName == consumerName
                         && e.Status == InboxEntryStatus.Completed,
                    cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            if (scope.HasValue)
            {
                await scope.Value.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask<int> PurgeExpiredEntriesAsync(
        DateTimeOffset olderThan,
        CancellationToken cancellationToken = default)
    {
        var (dbContext, scope) = await AcquireDbContextAsync(transaction: null, cancellationToken).ConfigureAwait(false);
        try
        {
            dbContext.ChangeTracker.Clear();

            List<InboxEntryEntity> toPurge;
            if (IsSqliteProvider(dbContext))
            {
                var completed = await dbContext.Set<InboxEntryEntity>()
                    .Where(e => e.Status == InboxEntryStatus.Completed)
                    .ToListAsync(cancellationToken)
                    .ConfigureAwait(false);

                toPurge = completed
                    .Where(e => e.ProcessedAt < olderThan)
                    .ToList();
            }
            else
            {
                toPurge = await dbContext.Set<InboxEntryEntity>()
                    .Where(e => e.Status == InboxEntryStatus.Completed && e.ProcessedAt < olderThan)
                    .Take(PurgeBatchSize)
                    .ToListAsync(cancellationToken)
                    .ConfigureAwait(false);
            }

            if (toPurge.Count == 0)
            {
                return 0;
            }

            dbContext.Set<InboxEntryEntity>().RemoveRange(toPurge);
            await dbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
            dbContext.ChangeTracker.Clear();
            return toPurge.Count;
        }
        finally
        {
            if (scope.HasValue)
            {
                await scope.Value.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private static async ValueTask<InboxClaimResult> ResolveConflictOutcomeAsync(
        TDbContext dbContext,
        string messageId,
        string consumerName,
        CancellationToken cancellationToken)
    {
        var current = await dbContext.Set<InboxEntryEntity>()
            .AsNoTracking()
            .FirstOrDefaultAsync(
                e => e.MessageId == messageId && e.ConsumerName == consumerName,
                cancellationToken)
            .ConfigureAwait(false);

        return current?.Status == InboxEntryStatus.Completed
            ? InboxClaimResult.AlreadyCompleted
            : InboxClaimResult.AlreadyInProgress;
    }

    private async ValueTask<(TDbContext DbContext, AsyncServiceScope? Scope)> AcquireDbContextAsync(
        IInboxTransactionContext? transaction,
        CancellationToken cancellationToken)
    {
        if (transaction is null)
        {
            if (_serviceProvider is not null)
            {
                var scope = _serviceProvider.CreateAsyncScope();
                var scopedCtx = scope.ServiceProvider.GetRequiredService<TDbContext>();
                return (scopedCtx, scope);
            }

            var directCtx = _directDbContext!;
            if (directCtx.Database.IsRelational() && directCtx.Database.CurrentTransaction is { } staleEfTx)
            {
                var underlyingTx = staleEfTx.GetDbTransaction();
                if (underlyingTx.Connection is null)
                {
                    await directCtx.Database.UseTransactionAsync(null, cancellationToken).ConfigureAwait(false);
                }
            }

            return (directCtx, null);
        }

        if (transaction.Connection is TDbContext txDbContext)
        {
            if (transaction.Transaction is null)
            {
                throw new InvalidOperationException("The provided IInboxTransactionContext has no active transaction.");
            }

            return (txDbContext, null);
        }

        var rawConn = transaction is IRelationalInboxTransactionContext relTx ? relTx.Connection : transaction.Connection as DbConnection;
        var rawTx = transaction is IRelationalInboxTransactionContext relTxObj ? relTxObj.Transaction : transaction.Transaction as DbTransaction;

        if (rawConn is null || rawTx is null)
        {
            throw new InvalidOperationException(
                $"EntityFrameworkCoreInboxStore<{typeof(TDbContext).Name}> requires an IRelationalInboxTransactionContext or TDbContext transaction.");
        }

        if (rawTx.Connection is null)
        {
            throw new InvalidOperationException("The provided relational DbTransaction has already completed or been disposed.");
        }

        AsyncServiceScope? createdScope = null;
        TDbContext targetContext;
        if (_serviceProvider is not null)
        {
            var s = _serviceProvider.CreateAsyncScope();
            createdScope = s;
            targetContext = s.ServiceProvider.GetRequiredService<TDbContext>();
        }
        else
        {
            targetContext = _directDbContext!;
        }

        try
        {
            if (!targetContext.Database.IsRelational())
            {
                throw new InvalidOperationException(
                    $"Cannot enlist non-relational DbContext '{typeof(TDbContext).Name}' in an ADO.NET DbTransaction.");
            }

            var currentEfTx = targetContext.Database.CurrentTransaction;
            if (currentEfTx is null || !ReferenceEquals(currentEfTx.GetDbTransaction(), rawTx))
            {
                if (currentEfTx is not null)
                {
                    await targetContext.Database.UseTransactionAsync(null, cancellationToken).ConfigureAwait(false);
                }

                if (!ReferenceEquals(targetContext.Database.GetDbConnection(), rawConn))
                {
                    targetContext.Database.SetDbConnection(rawConn, contextOwnsConnection: false);
                }

                await targetContext.Database.UseTransactionAsync(rawTx, cancellationToken).ConfigureAwait(false);
            }

            return (targetContext, createdScope);
        }
        catch
        {
            if (createdScope.HasValue)
            {
                await createdScope.Value.DisposeAsync().ConfigureAwait(false);
            }

            throw;
        }
    }

    private static bool IsSqliteProvider(TDbContext dbContext) =>
        string.Equals(dbContext.Database.ProviderName, "Microsoft.EntityFrameworkCore.Sqlite", StringComparison.Ordinal);
}
