// Copyright © Erickson Lopez. MIT License.
using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Inbox.Storage;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace EricksonLopez.Inbox.Tests;

public sealed class InMemoryInboxStoreTests
{
    private static readonly TimeSpan DefaultLease = TimeSpan.FromMinutes(5);

    [Fact]
    public void Constructor_WithTimeProvider_InitializesProperly()
    {
        var fakeTime = new FakeTimeProvider();
        var store = new InMemoryInboxStore(fakeTime);
        store.Count.Should().Be(0);
        store.TimeProvider.Should().BeSameAs(fakeTime);

        var defaultStore = new InMemoryInboxStore();
        defaultStore.Count.Should().Be(0);
        defaultStore.TimeProvider.Should().BeSameAs(TimeProvider.System);
    }

    [Fact]
    public async Task TryClaimAsync_NullOrInvalidArguments_ThrowExpectedExceptions()
    {
        var store = new InMemoryInboxStore();

        Func<Task> act1 = async () => await store.TryClaimAsync(null!, DefaultLease);
        await act1.Should().ThrowAsync<ArgumentNullException>().WithParameterName("entry");

        Func<Task> act2 = async () => await store.TryClaimAsync(new InboxEntry(null!, "consumer", DateTimeOffset.UtcNow), DefaultLease);
        await act2.Should().ThrowAsync<ArgumentNullException>().WithParameterName("entry.MessageId");

        Func<Task> act3 = async () => await store.TryClaimAsync(new InboxEntry("msg-1", null!, DateTimeOffset.UtcNow), DefaultLease);
        await act3.Should().ThrowAsync<ArgumentNullException>().WithParameterName("entry.ConsumerName");

        Func<Task> actZero = async () => await store.TryClaimAsync(new InboxEntry("msg-1", "consumer", DateTimeOffset.UtcNow), TimeSpan.Zero);
        await actZero.Should().ThrowAsync<ArgumentOutOfRangeException>().WithParameterName("leaseDuration");

        Func<Task> actNegative = async () => await store.TryClaimAsync(new InboxEntry("msg-1", "consumer", DateTimeOffset.UtcNow), TimeSpan.FromTicks(-1));
        await actNegative.Should().ThrowAsync<ArgumentOutOfRangeException>().WithParameterName("leaseDuration");

        using var cts = new CancellationTokenSource();
        cts.Cancel();
        Func<Task> actCanceled = async () => await store.TryClaimAsync(new InboxEntry("msg-1", "consumer", DateTimeOffset.UtcNow), DefaultLease, cancellationToken: cts.Token);
        await actCanceled.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task CompleteReleaseHasBeenProcessedAndPurge_NullOrCanceledArguments_ThrowExpectedExceptions()
    {
        var store = new InMemoryInboxStore();

        Func<Task> c1 = async () => await store.CompleteAsync(null!, "consumer");
        await c1.Should().ThrowAsync<ArgumentNullException>().WithParameterName("messageId");

        Func<Task> c2 = async () => await store.CompleteAsync("msg", null!);
        await c2.Should().ThrowAsync<ArgumentNullException>().WithParameterName("consumerName");

        Func<Task> r1 = async () => await store.ReleaseAsync(null!, "consumer");
        await r1.Should().ThrowAsync<ArgumentNullException>().WithParameterName("messageId");

        Func<Task> r2 = async () => await store.ReleaseAsync("msg", null!);
        await r2.Should().ThrowAsync<ArgumentNullException>().WithParameterName("consumerName");

        Func<Task> h1 = async () => await store.HasBeenProcessedAsync(null!, "consumer");
        await h1.Should().ThrowAsync<ArgumentNullException>().WithParameterName("messageId");

        Func<Task> h2 = async () => await store.HasBeenProcessedAsync("msg", null!);
        await h2.Should().ThrowAsync<ArgumentNullException>().WithParameterName("consumerName");

        using var cts = new CancellationTokenSource();
        cts.Cancel();

        Func<Task> cc = async () => await store.CompleteAsync("msg", "consumer", cancellationToken: cts.Token);
        await cc.Should().ThrowAsync<OperationCanceledException>();

        Func<Task> rc = async () => await store.ReleaseAsync("msg", "consumer", cancellationToken: cts.Token);
        await rc.Should().ThrowAsync<OperationCanceledException>();

        Func<Task> hc = async () => await store.HasBeenProcessedAsync("msg", "consumer", cancellationToken: cts.Token);
        await hc.Should().ThrowAsync<OperationCanceledException>();

        Func<Task> pc = async () => await store.PurgeExpiredEntriesAsync(DateTimeOffset.UtcNow, cts.Token);
        await pc.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task TwoPhaseLifecycle_ClaimCompleteAndDuplicate_TransitionsCorrectly()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 14, 10, 0, 0, TimeSpan.Zero));
        var store = new InMemoryInboxStore(fakeTime);
        var entry = new InboxEntry("msg-1", "consumer-A", fakeTime.GetUtcNow());

        var claim = await store.TryClaimAsync(entry, DefaultLease);
        claim.Should().Be(InboxClaimResult.Claimed);
        store.Count.Should().Be(1);
        (await store.HasBeenProcessedAsync("msg-1", "consumer-A")).Should().BeFalse();

        // While lease is active, duplicate delivery returns AlreadyInProgress
        fakeTime.Advance(TimeSpan.FromMinutes(4));
        var activeDup = await store.TryClaimAsync(entry, DefaultLease);
        activeDup.Should().Be(InboxClaimResult.AlreadyInProgress);

        // Complete transitions InProgress -> Completed and clears lease
        var completed = await store.CompleteAsync("msg-1", "consumer-A");
        completed.Should().BeTrue();
        (await store.HasBeenProcessedAsync("msg-1", "consumer-A")).Should().BeTrue();

        // Completing again or completing non-existent returns false
        (await store.CompleteAsync("msg-1", "consumer-A")).Should().BeFalse();
        (await store.CompleteAsync("missing", "consumer-A")).Should().BeFalse();

        // Even after original lease window would have elapsed, Completed stays AlreadyCompleted forever (until purge)
        fakeTime.Advance(TimeSpan.FromHours(2));
        var completedDup = await store.TryClaimAsync(entry, DefaultLease);
        completedDup.Should().Be(InboxClaimResult.AlreadyCompleted);
    }

    [Fact]
    public async Task TryClaimAsync_ExpiredLeaseAtExactBoundaryAndAfter_AllowsLeaseSteal()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 14, 10, 0, 0, TimeSpan.Zero));
        var store = new InMemoryInboxStore(fakeTime);

        var first = await store.TryClaimAsync(new InboxEntry("msg-lease", "consumer-A", fakeTime.GetUtcNow()), TimeSpan.FromMinutes(5));
        first.Should().Be(InboxClaimResult.Claimed);

        // 1 tick before expiration -> still AlreadyInProgress
        fakeTime.Advance(TimeSpan.FromMinutes(5) - TimeSpan.FromTicks(1));
        var beforeExpiry = await store.TryClaimAsync(new InboxEntry("msg-lease", "consumer-A", fakeTime.GetUtcNow()), TimeSpan.FromMinutes(5));
        beforeExpiry.Should().Be(InboxClaimResult.AlreadyInProgress);

        // Exact expiration boundary (LockedUntil == now) -> lease stolen -> Claimed
        fakeTime.Advance(TimeSpan.FromTicks(1));
        var atExpiry = await store.TryClaimAsync(new InboxEntry("msg-lease", "consumer-A", fakeTime.GetUtcNow()), TimeSpan.FromMinutes(5));
        atExpiry.Should().Be(InboxClaimResult.Claimed);
    }

    [Fact]
    public async Task ReleaseAsync_RemovesInProgressOnly_AndNeverDeletesCompleted()
    {
        var store = new InMemoryInboxStore();
        var now = DateTimeOffset.UtcNow;

        (await store.ReleaseAsync("missing", "consumer-A")).Should().BeFalse();

        await store.TryClaimAsync(new InboxEntry("msg-1", "consumer-A", now), DefaultLease);
        (await store.ReleaseAsync("msg-1", "consumer-A")).Should().BeTrue();
        store.Count.Should().Be(0);

        // Immediate retry after release succeeds
        (await store.TryClaimAsync(new InboxEntry("msg-1", "consumer-A", now), DefaultLease)).Should().Be(InboxClaimResult.Claimed);
        (await store.CompleteAsync("msg-1", "consumer-A")).Should().BeTrue();

        // ReleaseAsync MUST NOT delete a Completed entry
        (await store.ReleaseAsync("msg-1", "consumer-A")).Should().BeFalse();
        store.Count.Should().Be(1);
        (await store.HasBeenProcessedAsync("msg-1", "consumer-A")).Should().BeTrue();
    }

    [Fact]
    public async Task TryClaimAsync_SameMessageDifferentConsumer_ClaimsBothIndependently()
    {
        var store = new InMemoryInboxStore();
        var entry1 = new InboxEntry("msg-1", "consumer-A", DateTimeOffset.UtcNow);
        var entry2 = new InboxEntry("msg-1", "consumer-B", DateTimeOffset.UtcNow);

        var first = await store.TryClaimAsync(entry1, DefaultLease);
        var second = await store.TryClaimAsync(entry2, DefaultLease);

        first.Should().Be(InboxClaimResult.Claimed);
        second.Should().Be(InboxClaimResult.Claimed);
        store.Count.Should().Be(2);
    }

    [Fact]
    public async Task PurgeExpiredEntriesAsync_PurgesStrictlyOlderCompletedOnly_PreservingInProgressAndBoundary()
    {
        var store = new InMemoryInboxStore();
        var threshold = new DateTimeOffset(2026, 8, 23, 10, 0, 0, TimeSpan.Zero);

        await store.TryClaimAsync(new InboxEntry("older-completed", "consumer-A", threshold.AddSeconds(-1)), DefaultLease);
        await store.CompleteAsync("older-completed", "consumer-A");

        await store.TryClaimAsync(new InboxEntry("older-inprogress", "consumer-A", threshold.AddMinutes(-10)), DefaultLease);

        await store.TryClaimAsync(new InboxEntry("exact-completed", "consumer-A", threshold), DefaultLease);
        await store.CompleteAsync("exact-completed", "consumer-A");

        await store.TryClaimAsync(new InboxEntry("newer-completed", "consumer-A", threshold.AddSeconds(1)), DefaultLease);
        await store.CompleteAsync("newer-completed", "consumer-A");

        store.Count.Should().Be(4);

        var purged = await store.PurgeExpiredEntriesAsync(threshold, CancellationToken.None);

        purged.Should().Be(1);
        store.Count.Should().Be(3);
        (await store.HasBeenProcessedAsync("older-completed", "consumer-A")).Should().BeFalse();
        (await store.HasBeenProcessedAsync("exact-completed", "consumer-A")).Should().BeTrue();
        (await store.HasBeenProcessedAsync("newer-completed", "consumer-A")).Should().BeTrue();
        // In-progress entry was NOT purged
        (await store.CompleteAsync("older-inprogress", "consumer-A")).Should().BeTrue();
    }

    [Fact]
    public async Task TryClaimAsync_HighConcurrencyRace_StrictlyOneWorkerWinsClaim()
    {
        var store = new InMemoryInboxStore();
        var entry = new InboxEntry("race-msg-1", "race-consumer", DateTimeOffset.UtcNow);

        var results = await Task.WhenAll(
            Enumerable.Range(0, 32).Select(_ => Task.Run(async () => await store.TryClaimAsync(entry, DefaultLease))));

        results.Count(r => r == InboxClaimResult.Claimed).Should().Be(1);
        results.Count(r => r == InboxClaimResult.AlreadyInProgress).Should().Be(31);
    }

    [Fact]
    public async Task Clear_RemovesAllEntries()
    {
        var store = new InMemoryInboxStore();
        await store.TryClaimAsync(new InboxEntry("msg-1", "consumer-A", DateTimeOffset.UtcNow), DefaultLease);
        await store.TryClaimAsync(new InboxEntry("msg-2", "consumer-A", DateTimeOffset.UtcNow), DefaultLease);
        store.Count.Should().Be(2);

        store.Clear();
        store.Count.Should().Be(0);
    }
}
