// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Inbox.Storage;
using Xunit;

namespace EricksonLopez.Inbox.Tests;

public sealed class InboxDeadLetterStoreTests
{
    [Fact]
    public async Task InMemoryInboxDeadLetterStore_Record_Replay_ReplayBatch_Purge_And_Metrics_WorkEndToEnd()
    {
        var store = new InMemoryInboxDeadLetterStore();
        var now = new DateTimeOffset(2026, 11, 24, 19, 0, 0, TimeSpan.Zero);
        var e1 = new InboxDeadLetterEntry(Guid.NewGuid(), "Sales.InvoiceIssued", "{\"id\":1}", now.AddMinutes(-30), 5, now.AddMinutes(-20), "Timeout");
        var e2 = new InboxDeadLetterEntry(Guid.NewGuid(), "Inventory.StockAdjusted", "{\"id\":2}", now.AddMinutes(-15), 3, now.AddMinutes(-5), "Constraint");
        var e3 = new InboxDeadLetterEntry(Guid.NewGuid(), "Sales.InvoiceIssued", "{\"id\":3}", now.AddMinutes(-10), 2, now.AddMinutes(-2), "Conflict");

        await store.RecordDeadLetterAsync(e1);
        await store.RecordDeadLetterAsync(e2);
        await store.RecordDeadLetterAsync(e3);

        var filtered = await store.GetDeadLettersAsync(limit: 10, offset: 0, messageType: "Sales.InvoiceIssued");
        filtered.Should().HaveCount(2);

        var metricsBefore = await store.GetMetricsAsync();
        metricsBefore.DeadLetterCount.Should().Be(3);
        metricsBefore.OldestDeadLetterAt.Should().Be(e1.FailedAt);
        metricsBefore.DeadLettersByMessageType["Sales.InvoiceIssued"].Should().Be(2);

        var replayed = await store.ReplayAsync(e1.Id);
        replayed.Should().BeTrue();
        (await store.ReplayAsync(Guid.NewGuid())).Should().BeFalse();
        (await store.GetByIdAsync(e1.Id)).Should().BeNull();
        store.ReplayedEntries.Should().ContainSingle(x => x.Id == e1.Id);

        var batchReplayed = await store.ReplayBatchAsync(new[] { e3.Id, Guid.NewGuid() });
        batchReplayed.Should().Be(1);

        var purged = await store.PurgeAsync(failedBefore: now, messageType: "Inventory.StockAdjusted");
        purged.Should().Be(1);
        (await store.GetMetricsAsync()).DeadLetterCount.Should().Be(0);
    }
}
