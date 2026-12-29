// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.EntityFrameworkCore.Entities;
using EricksonLopez.Outbox.Persistence;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace EricksonLopez.Outbox.EntityFrameworkCore;

/// <summary>
/// Provides an Entity Framework Core implementation of <see cref="IDeadLetterRepository"/>.
/// </summary>
/// <typeparam name="TDbContext">The application's <see cref="DbContext"/> type that contains outbox entities.</typeparam>
public class EntityFrameworkCoreDeadLetterRepository<TDbContext> : IDeadLetterRepository
    where TDbContext : DbContext
{
    private readonly IServiceProvider _serviceProvider;

    /// <summary>
    /// Initializes a new instance of the <see cref="EntityFrameworkCoreDeadLetterRepository{TDbContext}"/> class.
    /// </summary>
    /// <param name="serviceProvider">The service provider used to create async DI scopes for resolving <typeparamref name="TDbContext"/>.</param>
    /// <exception cref="ArgumentNullException"><paramref name="serviceProvider"/> is <see langword="null"/>.</exception>
    public EntityFrameworkCoreDeadLetterRepository(IServiceProvider serviceProvider)
    {
        ArgumentNullException.ThrowIfNull(serviceProvider);
        _serviceProvider = serviceProvider;
    }

    /// <inheritdoc/>
    public bool IsFirstPartyImplementation => true;

    /// <inheritdoc/>
    public async ValueTask InsertAsync(
        DeadLetterMessage message,
        IOutboxTransactionContext? transaction,
        CancellationToken cancellationToken = default)
    {
        var entity = DeadLetterMessageEntity.FromModel(message);

        if (transaction?.Connection is TDbContext txDbContext)
        {
            var exists = await txDbContext.Set<DeadLetterMessageEntity>()
                .AnyAsync(d => d.Id == entity.Id, cancellationToken)
                .ConfigureAwait(false);
            if (!exists)
            {
                txDbContext.Set<DeadLetterMessageEntity>().Add(entity);
                await txDbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
            }

            return;
        }

        await using var scope = _serviceProvider.CreateAsyncScope();
        var dbContext = scope.ServiceProvider.GetRequiredService<TDbContext>();
        var alreadyExists = await dbContext.Set<DeadLetterMessageEntity>()
            .AnyAsync(d => d.Id == entity.Id, cancellationToken)
            .ConfigureAwait(false);
        if (alreadyExists)
        {
            return;
        }

        dbContext.Set<DeadLetterMessageEntity>().Add(entity);
        try
        {
            await dbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (DbUpdateException)
        {
            // Idempotent duplicate dead-letter insert (FW-021).
        }
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<DeadLetterMessage>> GetAsync(
        int limit = 100,
        DateTimeOffset? after = null,
        CancellationToken cancellationToken = default)
    {
        if (limit <= 0)
        {
            return Array.Empty<DeadLetterMessage>();
        }

        await using var scope = _serviceProvider.CreateAsyncScope();
        var dbContext = scope.ServiceProvider.GetRequiredService<TDbContext>();

        if (string.Equals(dbContext.Database.ProviderName, "Microsoft.EntityFrameworkCore.Sqlite", StringComparison.Ordinal))
        {
            var all = await dbContext.Set<DeadLetterMessageEntity>()
                .AsNoTracking()
                .ToListAsync(cancellationToken)
                .ConfigureAwait(false);

            var filtered = after.HasValue ? all.Where(d => d.DeadLetteredAt > after.Value) : all;
            return filtered
                .OrderBy(d => d.DeadLetteredAt)
                .ThenBy(d => d.Id)
                .Take(limit)
                .Select(e => e.ToModel())
                .ToList();
        }

        IQueryable<DeadLetterMessageEntity> query = dbContext.Set<DeadLetterMessageEntity>().AsNoTracking();
        if (after.HasValue)
        {
            query = query.Where(d => d.DeadLetteredAt > after.Value);
        }

        var entities = await query
            .OrderBy(d => d.DeadLetteredAt)
            .ThenBy(d => d.Id)
            .Take(limit)
            .ToListAsync(cancellationToken)
            .ConfigureAwait(false);

        return entities.Select(e => e.ToModel()).ToList();
    }

    /// <inheritdoc/>
    public async ValueTask DeleteAsync(
        Guid id,
        CancellationToken cancellationToken = default)
    {
        await using var scope = _serviceProvider.CreateAsyncScope();
        var dbContext = scope.ServiceProvider.GetRequiredService<TDbContext>();

        var existing = await dbContext.Set<DeadLetterMessageEntity>()
            .FindAsync(new object[] { id }, cancellationToken)
            .ConfigureAwait(false);

        if (existing != null)
        {
            dbContext.Set<DeadLetterMessageEntity>().Remove(existing);
            await dbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc/>
    public async ValueTask PurgeAsync(
        DateTimeOffset olderThan,
        CancellationToken cancellationToken = default)
    {
        await using var scope = _serviceProvider.CreateAsyncScope();
        var dbContext = scope.ServiceProvider.GetRequiredService<TDbContext>();
        List<DeadLetterMessageEntity> oldMessages;

        if (string.Equals(dbContext.Database.ProviderName, "Microsoft.EntityFrameworkCore.Sqlite", StringComparison.Ordinal))
        {
            var all = await dbContext.Set<DeadLetterMessageEntity>().ToListAsync(cancellationToken).ConfigureAwait(false);
            oldMessages = all.Where(d => d.DeadLetteredAt < olderThan).ToList();
        }
        else
        {
            oldMessages = await dbContext.Set<DeadLetterMessageEntity>()
                .Where(d => d.DeadLetteredAt < olderThan)
                .ToListAsync(cancellationToken)
                .ConfigureAwait(false);
        }

        if (oldMessages.Count > 0)
        {
            dbContext.Set<DeadLetterMessageEntity>().RemoveRange(oldMessages);
            await dbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}
