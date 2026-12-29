// Copyright © Erickson Lopez. MIT License.
using System;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Persistence;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Storage;
using Sample.OrderService.Domain.Aggregates.OrderAggregate;
using Sample.OrderService.Shared;

namespace Sample.OrderService.Infrastructure.Interceptors;

public sealed class PublishDomainEventsInterceptor : SaveChangesInterceptor
{
    private readonly IOutbox _outbox;
    private readonly ConditionalWeakTable<DbContext, IDbContextTransaction> _ownedTransactions = new();

    public PublishDomainEventsInterceptor(IOutbox outbox)
    {
        _outbox = outbox;
    }

    public override async ValueTask<InterceptionResult<int>> SavingChangesAsync(
        DbContextEventData eventData,
        InterceptionResult<int> result,
        CancellationToken cancellationToken = default)
    {
        var dbContext = eventData.Context;
        if (dbContext is null)
        {
            return await base.SavingChangesAsync(eventData, result, cancellationToken);
        }

        var entities = dbContext.ChangeTracker
            .Entries<AggregateRoot>()
            .Where(static x => x.Entity.DomainEvents.Count > 0)
            .ToList();

        if (entities.Count == 0)
        {
            return await base.SavingChangesAsync(eventData, result, cancellationToken);
        }

        var domainEvents = entities
            .SelectMany(static x => x.Entity.DomainEvents)
            .ToList();

        entities.ForEach(static x => x.Entity.ClearDomainEvents());

        // Enlist in the caller's active DbTransaction when present; otherwise open a transaction
        // owned across SaveChangesAsync and commit ONLY in SavedChangesAsync after EF Core persists entities.
        var activeTransaction = dbContext.Database.CurrentTransaction;
        if (activeTransaction is null)
        {
            activeTransaction = await dbContext.Database.BeginTransactionAsync(cancellationToken);
            _ownedTransactions.AddOrUpdate(dbContext, activeTransaction);
        }

        var outboxTransactionContext = activeTransaction.GetDbTransaction().ToOutboxContext();

        foreach (var domainEvent in domainEvents)
        {
            await StoreConcreteDomainEventAsync(domainEvent, outboxTransactionContext, cancellationToken);
        }

        return await base.SavingChangesAsync(eventData, result, cancellationToken);
    }

    public override async ValueTask<int> SavedChangesAsync(
        SaveChangesCompletedEventData eventData,
        int result,
        CancellationToken cancellationToken = default)
    {
        if (eventData.Context is { } dbContext &&
            _ownedTransactions.TryGetValue(dbContext, out var ownedTransaction))
        {
            _ownedTransactions.Remove(dbContext);
            try
            {
                await ownedTransaction.CommitAsync(cancellationToken);
            }
            finally
            {
                await ownedTransaction.DisposeAsync();
            }
        }

        return await base.SavedChangesAsync(eventData, result, cancellationToken);
    }

    public override async Task SaveChangesFailedAsync(
        DbContextErrorEventData eventData,
        CancellationToken cancellationToken = default)
    {
        if (eventData.Context is { } dbContext &&
            _ownedTransactions.TryGetValue(dbContext, out var ownedTransaction))
        {
            _ownedTransactions.Remove(dbContext);
            try
            {
                await ownedTransaction.RollbackAsync(cancellationToken);
            }
            finally
            {
                await ownedTransaction.DisposeAsync();
            }
        }

        await base.SaveChangesFailedAsync(eventData, cancellationToken);
    }

    private ValueTask StoreConcreteDomainEventAsync(
        object domainEvent,
        IOutboxTransactionContext transactionContext,
        CancellationToken cancellationToken) =>
        domainEvent switch
        {
            OrderCreatedEvent created => _outbox.StoreAsync(created, transactionContext, cancellationToken),
            OrderConfirmedEvent confirmed => _outbox.StoreAsync(confirmed, transactionContext, cancellationToken),
            BatchTestEvent batch => _outbox.StoreAsync(batch, transactionContext, cancellationToken),
            _ => throw new InvalidOperationException(
                $"Unsupported domain event type '{domainEvent.GetType().FullName}'. Map concrete [OutboxMessage] types explicitly in {nameof(PublishDomainEventsInterceptor)}.")
        };
}
