// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox.Testing;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace EricksonLopez.Outbox.Testing.Tests;

public sealed class OutboxTestingFencingAndRenewalTests
{
    [Fact]
    public async Task FetchPendingAsync_IncrementsMonotonicFencingToken_AndRejectsStaleTokenMutations()
    {
        var time = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-13T00:00:00Z"));
        var repo = new FakeOutboxRepository(time);
        var msg = new OutboxMessage(
            Guid.NewGuid(),
            "order.created",
            new byte[] { 1, 2, 3 },
            "corr-1",
            null,
            ReadOnlyMemory<byte>.Empty,
            time.GetUtcNow(),
            null,
            null,
            OutboxMessageStatus.Pending,
            0,
            null);

        await repo.InsertAsync(msg, null!);

        var firstClaim = await repo.FetchPendingAsync(10);
        firstClaim.Should().ContainSingle();
        firstClaim[0].FencingToken.Should().Be(1);

        // Expire lease and reclaim, then claim by second worker
        time.Advance(TimeSpan.FromMinutes(10));
        (await repo.ReclaimStaleMessagesAsync(TimeSpan.FromMinutes(5))).Should().Be(1);

        var secondClaim = await repo.FetchPendingAsync(10);
        secondClaim.Should().ContainSingle();
        secondClaim[0].FencingToken.Should().Be(2);

        // Stale firstClaim (token=1) attempts MarkAsDispatchedAsync, MarkAsFailedAsync, ReleaseInFlightAsync, RenewLeaseAsync -> all fenced!
        await repo.MarkAsDispatchedAsync(firstClaim);
        await repo.MarkAsFailedAsync(firstClaim, "stale-error", isDeadLetter: true);
        await repo.ReleaseInFlightAsync(firstClaim);
        (await repo.RenewLeaseAsync(firstClaim, TimeSpan.FromMinutes(5))).Should().Be(0);

        repo.Inner.GetInFlight().Should().ContainSingle();
        repo.Inner.GetDispatched().Should().BeEmpty();
        repo.Inner.GetFailed().Should().BeEmpty();

        // Active secondClaim (token=2) renews lease and dispatches cleanly
        (await repo.RenewLeaseAsync(secondClaim, TimeSpan.FromMinutes(5))).Should().Be(1);
        time.Advance(TimeSpan.FromMinutes(4));
        (await repo.ReclaimStaleMessagesAsync(TimeSpan.FromMinutes(5))).Should().Be(0);

        await repo.MarkAsDispatchedAsync(secondClaim);
        repo.Inner.GetDispatched().Should().ContainSingle();
        repo.Inner.GetInFlight().Should().BeEmpty();
    }
}
