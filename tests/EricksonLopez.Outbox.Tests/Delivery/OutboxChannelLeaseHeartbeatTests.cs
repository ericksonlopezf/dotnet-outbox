// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox.Diagnostics;
using EricksonLopez.Outbox.Dispatcher;
using EricksonLopez.Outbox.MultiTenancy;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Delivery;

public sealed class OutboxChannelLeaseHeartbeatTests
{
    private sealed class PrefixRouter : ITenantBrokerRouter
    {
        public string ResolveDestination(string? tenantId, string baseDestination, string messageType)
            => string.IsNullOrWhiteSpace(tenantId) ? baseDestination : $"{tenantId}.{baseDestination}";
    }

    private sealed class BlockingPublisher : IBrokerPublisher
    {
        private readonly TaskCompletionSource _entered;
        private readonly TaskCompletionSource<DispatchResult> _unblock;

        public string? ObservedDestination { get; private set; }

        public BlockingPublisher(TaskCompletionSource entered, TaskCompletionSource<DispatchResult> unblock)
        {
            _entered = entered;
            _unblock = unblock;
        }

        public async ValueTask<DispatchResult> PublishRawAsync(OutboxMessage message, OutboxMessageMetadata metadata, DispatchContext context)
        {
            ObservedDestination = context.ResolveDestination(metadata.TenantId, "orders", metadata.MessageType ?? "order.created");
            _entered.TrySetResult();
            return await _unblock.Task.ConfigureAwait(false);
        }
    }

    private sealed class SpyRenewalRepository : IOutboxRepository
    {
        private readonly FakeOutboxRepository _inner;
        private readonly TaskCompletionSource<int> _renewedTcs;
        private int _renewCalls;

        public IReadOnlyList<OutboxMessage>? LastDispatched { get; private set; }

        public SpyRenewalRepository(FakeTimeProvider timeProvider, TaskCompletionSource<int> renewedTcs)
        {
            _inner = new FakeOutboxRepository(timeProvider);
            _renewedTcs = renewedTcs;
        }

        public ValueTask InsertAsync(OutboxMessage record, IOutboxTransactionContext transaction, CancellationToken cancellationToken = default)
            => _inner.InsertAsync(record, transaction, cancellationToken);

        public ValueTask InsertBatchAsync(ReadOnlyMemory<OutboxMessage> records, IOutboxTransactionContext transaction, CancellationToken cancellationToken = default)
            => _inner.InsertBatchAsync(records, transaction, cancellationToken);

        public ValueTask<IReadOnlyList<OutboxMessage>> FetchPendingAsync(int batchSize, CancellationToken cancellationToken = default)
            => _inner.FetchPendingAsync(batchSize, cancellationToken);

        public ValueTask MarkAsDispatchedAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken cancellationToken = default)
        {
            LastDispatched = messages;
            return _inner.MarkAsDispatchedAsync(messages, cancellationToken);
        }

        public ValueTask MarkAsFailedAsync(IReadOnlyList<OutboxMessage> messages, string error, bool isDeadLetter = false, CancellationToken cancellationToken = default)
            => _inner.MarkAsFailedAsync(messages, error, isDeadLetter, cancellationToken);

        public ValueTask<int> ReclaimStaleMessagesAsync(TimeSpan staleTimeout, CancellationToken cancellationToken = default)
            => _inner.ReclaimStaleMessagesAsync(staleTimeout, cancellationToken);

        public ValueTask<int> RenewLeaseAsync(IReadOnlyList<OutboxMessage> messages, TimeSpan leaseExtension, CancellationToken cancellationToken = default)
        {
            var count = Interlocked.Increment(ref _renewCalls);
            _renewedTcs.TrySetResult(count);
            return _inner.RenewLeaseAsync(messages, leaseExtension, cancellationToken);
        }

        public ValueTask ReleaseInFlightAsync(IReadOnlyList<OutboxMessage> messages, DateTimeOffset? deliverAt = null, CancellationToken cancellationToken = default)
            => _inner.ReleaseInFlightAsync(messages, deliverAt, cancellationToken);

        public ValueTask<long> GetPendingCountAsync(CancellationToken cancellationToken = default)
            => _inner.GetPendingCountAsync(cancellationToken);

        public ValueTask<OutboxMessage?> GetMessageAsync(Guid id, CancellationToken cancellationToken = default)
            => _inner.GetMessageAsync(id, cancellationToken);

        public ValueTask<OutboxMessage?> GetMessageAsync(Guid id, DateTimeOffset? createdAtHint, CancellationToken cancellationToken = default)
            => _inner.GetMessageAsync(id, createdAtHint, cancellationToken);

        public ValueTask<int> PurgeDispatchedMessagesAsync(DateTimeOffset cutoff, int batchSize = 1000, CancellationToken cancellationToken = default)
            => _inner.PurgeDispatchedMessagesAsync(cutoff, batchSize, cancellationToken);
    }

    [Fact]
    public async Task ProcessMessagesAsync_LongRunningPublish_AutomaticallyRenewsInFlightLeaseViaTimeProvider()
    {
        var fakeTime = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-13T12:00:00Z"));
        var publishEnteredTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var unblockPublishTcs = new TaskCompletionSource<DispatchResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        var leaseRenewedTcs = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);

        var repo = new SpyRenewalRepository(fakeTime, leaseRenewedTcs);
        var publisher = new BlockingPublisher(publishEnteredTcs, unblockPublishTcs);
        var router = new PrefixRouter();

        var services = new ServiceCollection();
        services.AddSingleton<IOutboxRepository>(repo);
        using var sp = services.BuildServiceProvider();

        var dispatcherOpts = Options.Create(new OutboxDispatcherOptions
        {
            ReclaimTimeout = TimeSpan.FromSeconds(30),
            LeaseRenewalInterval = TimeSpan.FromSeconds(10),
            EnableAutoLeaseRenewal = true,
            MaxDegreeOfParallelism = 1,
        });
        var runtimeOpts = Options.Create(new OutboxRuntimeOptions());
        using var metrics = new OutboxMetrics();

        var channel = new OutboxChannel(
            NullLogger<OutboxChannel>.Instance,
            publisher,
            dispatcherOpts,
            runtimeOpts,
            metrics,
            sp.GetRequiredService<IServiceScopeFactory>(),
            new DefaultErrorSanitizer(),
            fakeTime,
            tenantBrokerRouter: router);

        var seeded = new OutboxMessage(
            Guid.NewGuid(),
            "order.created",
            new byte[] { 1, 2 },
            "corr-1",
            null,
            ReadOnlyMemory<byte>.Empty,
            fakeTime.GetUtcNow(),
            null,
            null,
            OutboxMessageStatus.Pending,
            0,
            null)
        {
            TenantId = "tenant-alpha",
        };
        await repo.InsertAsync(seeded, null!);
        var claimed = await repo.FetchPendingAsync(1);
        claimed.Should().ContainSingle();

        using var cts = new CancellationTokenSource();
        var consumerTask = channel.ProcessMessagesAsync(cts.Token);

        await channel.WriteAsync(claimed[0], cts.Token);
        await publishEnteredTcs.Task;

        fakeTime.Advance(TimeSpan.FromSeconds(11));
        var observedCount = await leaseRenewedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
        observedCount.Should().BeGreaterThanOrEqualTo(1);
        publisher.ObservedDestination.Should().Be("tenant-alpha.orders");

        unblockPublishTcs.TrySetResult(DispatchResult.Ok());
        channel.Complete();
        await consumerTask.WaitAsync(TimeSpan.FromSeconds(5));

        repo.LastDispatched.Should().NotBeNull();
        repo.LastDispatched!.Should().ContainSingle().Which.FencingToken.Should().Be(1);
    }
}
