// Copyright © Erickson Lopez. MIT License.
using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Inbox.Configuration;
using EricksonLopez.Inbox.Hosting;
using EricksonLopez.Inbox.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace EricksonLopez.Inbox.Tests;

public sealed class InboxMutationKillTests
{
    [Fact]
    public void ClaimLeaseDuration_ZeroOrNegative_ThrowsArgumentOutOfRangeWithMessage()
    {
        var opts = new InboxOptions();
        Action actZero = () => opts.ClaimLeaseDuration = TimeSpan.Zero;
        Action actNeg = () => opts.ClaimLeaseDuration = TimeSpan.FromSeconds(-1);

        actZero.Should().Throw<ArgumentOutOfRangeException>().Which.Message.Should().NotBeNullOrWhiteSpace();
        actNeg.Should().Throw<ArgumentOutOfRangeException>().Which.Message.Should().NotBeNullOrWhiteSpace();
    }

    [Fact]
    public void AddInMemoryInbox_CalledTwice_RegistersCleanupServiceOnceAndRegistersDeadLetterStore()
    {
        var services = new ServiceCollection();
        services.AddInMemoryInbox();
        services.AddInMemoryInbox();

        services.Count(d => d.ServiceType == typeof(InboxCleanupBackgroundService)).Should().Be(1);
        services.Count(d => d.ServiceType == typeof(IHostedService)).Should().Be(1);

        using var sp = services.BuildServiceProvider();
        sp.GetRequiredService<IInboxDeadLetterStore>().Should().BeOfType<InMemoryInboxDeadLetterStore>();
        var bg = sp.GetRequiredService<InboxCleanupBackgroundService>();
        bg.Should().NotBeNull();
    }

    [Fact]
    public async Task TryClaimAsync_ZeroLeaseDuration_ThrowsWithNonEmptyMessage()
    {
        var store = new InMemoryInboxStore();
        var entry = new InboxEntry("msg-1", "consumer-1", DateTimeOffset.UtcNow);

        Func<Task> act = () => store.TryClaimAsync(entry, TimeSpan.Zero).AsTask();
        var ex = await act.Should().ThrowAsync<ArgumentOutOfRangeException>();
        ex.Which.Message.Should().NotBeNullOrWhiteSpace();
    }

    [Fact]
    public async Task InMemoryInboxDeadLetterStore_AllOperationsAndBoundaryCases_BehaveCorrectly()
    {
        var store = new InMemoryInboxDeadLetterStore();
        var baseTime = new DateTimeOffset(2026, 12, 1, 12, 0, 0, TimeSpan.Zero);

        Func<Task> actNullRecord = () => store.RecordDeadLetterAsync(null!).AsTask();
        await actNullRecord.Should().ThrowAsync<ArgumentNullException>();

        Func<Task> actNullBatch = () => store.ReplayBatchAsync(null!).AsTask();
        await actNullBatch.Should().ThrowAsync<ArgumentNullException>();

        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        var dummyEntry = new InboxDeadLetterEntry(Guid.NewGuid(), "TypeA", "{}", baseTime, 1, baseTime);

        await Assert.ThrowsAsync<OperationCanceledException>(() => store.RecordDeadLetterAsync(dummyEntry, cancelled.Token).AsTask());
        await Assert.ThrowsAsync<OperationCanceledException>(() => store.GetDeadLettersAsync(cancellationToken: cancelled.Token).AsTask());
        await Assert.ThrowsAsync<OperationCanceledException>(() => store.GetByIdAsync(Guid.NewGuid(), cancelled.Token).AsTask());
        await Assert.ThrowsAsync<OperationCanceledException>(() => store.ReplayAsync(Guid.NewGuid(), cancelled.Token).AsTask());
        await Assert.ThrowsAsync<OperationCanceledException>(() => store.ReplayBatchAsync([Guid.NewGuid()], cancelled.Token).AsTask());
        await Assert.ThrowsAsync<OperationCanceledException>(() => store.PurgeAsync(cancellationToken: cancelled.Token).AsTask());
        await Assert.ThrowsAsync<OperationCanceledException>(() => store.GetMetricsAsync(cancelled.Token).AsTask());

        var idLow = Guid.Parse("00000000-0000-0000-0000-000000000001");
        var idHigh = Guid.Parse("ffffffff-ffff-ffff-ffff-ffffffffffff");
        var idNewer = Guid.Parse("11111111-1111-1111-1111-111111111111");
        var idOtherType = Guid.Parse("22222222-2222-2222-2222-222222222222");

        await store.RecordDeadLetterAsync(new InboxDeadLetterEntry(idHigh, "TypeA", "{}", baseTime.AddMinutes(-10), 1, baseTime.AddMinutes(-5)));
        await store.RecordDeadLetterAsync(new InboxDeadLetterEntry(idLow, "TypeA", "{}", baseTime.AddMinutes(-10), 1, baseTime.AddMinutes(-5)));
        await store.RecordDeadLetterAsync(new InboxDeadLetterEntry(idNewer, "TypeA", "{}", baseTime, 2, baseTime));
        await store.RecordDeadLetterAsync(new InboxDeadLetterEntry(idOtherType, "TypeB", "{}", baseTime.AddMinutes(-10), 1, baseTime.AddMinutes(-5)));

        // Negative offset clamps to 0; OrderByDescending(FailedAt).ThenBy(Id) puts idNewer first, then idLow, then idHigh
        var page = await store.GetDeadLettersAsync(limit: 10, offset: -5, messageType: "TypeA");
        page.Select(x => x.Id).Should().Equal(idNewer, idLow, idHigh);

        // ReplayBatchAsync tracks only actually removed entries in ReplayedEntries
        var missingId = Guid.NewGuid();
        int replayedCount = await store.ReplayBatchAsync([idLow, missingId]);
        replayedCount.Should().Be(1);
        store.ReplayedEntries.Select(e => e.Id).Should().Equal(idLow);

        // Boundary FailedAt == cutoff must NOT be purged (>= cutoff), and TypeB must NOT be purged when messageType="TypeA"
        int purged = await store.PurgeAsync(failedBefore: baseTime, messageType: "TypeA");
        purged.Should().Be(1); // Only idHigh (TypeA, FailedAt < baseTime)
        (await store.GetByIdAsync(idNewer)).Should().NotBeNull(); // FailedAt == baseTime retained
        (await store.GetByIdAsync(idOtherType)).Should().NotBeNull(); // TypeB retained

        // Purge with whitespace messageType leaves remaining entries purged when failedBefore covers them
        int purgedRest = await store.PurgeAsync(failedBefore: baseTime.AddMinutes(1), messageType: "   ");
        purgedRest.Should().Be(2);
        var metrics = await store.GetMetricsAsync();
        metrics.DeadLetterCount.Should().Be(0);
    }

    [Fact]
    public async Task InboxCleanupBackgroundService_DiFallbackNullLoggerAndTimeProvider_ExecutesCleanly()
    {
        var services = new ServiceCollection();
        services.AddInMemoryInbox(opts =>
        {
            opts.EnableAutomaticCleanup = true;
            opts.CleanupInterval = TimeSpan.FromMilliseconds(10);
        });

        await using var sp = services.BuildServiceProvider();
        var svc = sp.GetRequiredService<InboxCleanupBackgroundService>();
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(80));
        var ex = await Record.ExceptionAsync(async () =>
        {
            await svc.StartAsync(cts.Token);
            await Task.Delay(50);
            await svc.StopAsync(CancellationToken.None);
        });
        ex.Should().BeNull();
        svc.ExecuteTask?.IsFaulted.Should().BeFalse();
    }
}
