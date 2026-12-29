// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox;
using EricksonLopez.Inbox.Persistence;
using EricksonLopez.Outbox.Persistence;
using MassTransit;
using Microsoft.Extensions.DependencyInjection;

namespace EricksonLopez.Outbox.MassTransit;

/// <summary>
/// Provides a MassTransit consume filter that enforces two-phase lease-fenced Inbox idempotency
/// per <c>{Queue}:{MessageType}</c> backed by <see cref="IInboxStore"/>.
/// </summary>
/// <typeparam name="T">The type of the message being consumed.</typeparam>
public sealed class InboxIdempotencyFilter<T> : IFilter<ConsumeContext<T>>
    where T : class
{
    private static readonly TimeSpan DefaultLeaseDuration = TimeSpan.FromMinutes(5);

    private readonly TimeSpan _leaseDuration;
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Initializes a new instance of the <see cref="InboxIdempotencyFilter{T}"/> class with the default 5-minute claim lease.
    /// </summary>
    public InboxIdempotencyFilter()
        : this(DefaultLeaseDuration, TimeProvider.System)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="InboxIdempotencyFilter{T}"/> class with an explicit claim lease duration and time provider.
    /// </summary>
    /// <param name="leaseDuration">The duration of the in-progress claim lease. Must be strictly greater than <see cref="TimeSpan.Zero"/>.</param>
    /// <param name="timeProvider">Optional time provider for claim timestamps.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="leaseDuration"/> is less than or equal to <see cref="TimeSpan.Zero"/>.</exception>
    public InboxIdempotencyFilter(TimeSpan leaseDuration, TimeProvider? timeProvider = null)
    {
        if (leaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(leaseDuration), leaseDuration, "Lease duration must be strictly greater than TimeSpan.Zero.");
        }

        _leaseDuration = leaseDuration;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Processes the MassTransit consume pipeline through two-phase lease-fenced inbox idempotency before invoking the next filter.
    /// </summary>
    /// <param name="context">The consume context carrying the incoming message and scoped service provider payload.</param>
    /// <param name="next">The next pipe stage to invoke when the message lease is newly acquired.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous filter execution.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="context"/> or <paramref name="next"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException">No scoped <see cref="IServiceProvider"/> or <see cref="IInboxStore"/> is configured.</exception>
    /// <exception cref="InboxMessageInProgressException">Another consumer worker currently holds an active in-progress lease for this message.</exception>
    public async Task Send(ConsumeContext<T> context, IPipe<ConsumeContext<T>> next)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(next);

        var messageId = context.MessageId?.ToString();
        if (string.IsNullOrWhiteSpace(messageId))
        {
            await next.Send(context).ConfigureAwait(false);
            return;
        }

        if (!context.TryGetPayload(out IServiceProvider? serviceProvider) || serviceProvider is null)
        {
            throw new InvalidOperationException(
                $"InboxIdempotencyFilter<{typeof(T).Name}> requires a scoped IServiceProvider payload on ConsumeContext.");
        }

        var inboxStore = serviceProvider.GetService<IInboxStore>();
        if (inboxStore is null)
        {
            throw new InvalidOperationException(
                $"InboxIdempotencyFilter<{typeof(T).Name}> requires an IInboxStore registered in the scoped IServiceProvider.");
        }

        var inboxTransaction = ResolveInboxTransactionContext(serviceProvider);

        var inputAddress = context.ReceiveContext?.InputAddress?.ToString();
        var queueName = string.IsNullOrEmpty(inputAddress) ? "UnknownQueue" : inputAddress;
        var consumerId = $"{queueName}:{typeof(T).FullName}";

        var now = _timeProvider.GetUtcNow();
        var entry = new InboxEntry(
            messageId,
            consumerId,
            now,
            InboxEntryStatus.InProgress,
            now.Add(_leaseDuration));

        var claimResult = await inboxStore
            .TryClaimAsync(entry, _leaseDuration, inboxTransaction, context.CancellationToken)
            .ConfigureAwait(false);

        if (claimResult == InboxClaimResult.AlreadyCompleted)
        {
            return;
        }

        if (claimResult == InboxClaimResult.AlreadyInProgress)
        {
            throw new InboxMessageInProgressException(messageId, consumerId);
        }

        try
        {
            await next.Send(context).ConfigureAwait(false);
        }
        catch
        {
            if (inboxTransaction is null)
            {
                try
                {
                    await inboxStore
                        .ReleaseAsync(messageId, consumerId, transaction: null, CancellationToken.None)
                        .ConfigureAwait(false);
                }
                catch
                {
                    // Best-effort lease release; original consumer exception must propagate to MassTransit retry pipeline.
                }
            }

            throw;
        }

        await inboxStore
            .CompleteAsync(messageId, consumerId, inboxTransaction, context.CancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Probes the filter to expose its configuration in the MassTransit topology graph.
    /// </summary>
    /// <param name="context">The probe context that inspects the filter pipeline.</param>
    public void Probe(ProbeContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        context.CreateFilterScope("ericksonlopez-outbox-idempotency");
    }

    private static IInboxTransactionContext? ResolveInboxTransactionContext(IServiceProvider serviceProvider)
    {
        var explicitInboxTx = serviceProvider.GetService<IInboxTransactionContext>();
        if (explicitInboxTx is not null)
        {
            return explicitInboxTx;
        }

        var outboxTx = serviceProvider.GetService<IOutboxTransactionContext>()
            ?? serviceProvider.GetService<IOutboxTransactionContextAccessor>()?.Current;

        if (outboxTx is IRelationalOutboxTransactionContext relOutboxTx && relOutboxTx.DbTransaction is not null)
        {
            if (relOutboxTx.DbConnection is not null)
            {
                return new DbInboxTransactionContext(relOutboxTx.DbConnection, relOutboxTx.DbTransaction);
            }

            if (relOutboxTx.DbTransaction.Connection is not null)
            {
                return new DbInboxTransactionContext(relOutboxTx.DbTransaction);
            }
        }

        if (outboxTx?.Transaction is DbTransaction rawDbTx)
        {
            if (outboxTx.Connection is DbConnection rawDbConn)
            {
                return new DbInboxTransactionContext(rawDbConn, rawDbTx);
            }

            if (rawDbTx.Connection is not null)
            {
                return new DbInboxTransactionContext(rawDbTx);
            }
        }

        return null;
    }
}
