// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox.Persistence;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Persistence;

public class IOutboxRepositoryTests
{
    [Fact]
    public void IOutboxRepository_AllContractMethods_AreAbstractWithZeroSilentDefaultImplementations()
    {
        var methods = typeof(IOutboxRepository).GetMethods(BindingFlags.Public | BindingFlags.Instance);
        methods.Should().NotBeEmpty();
        foreach (var method in methods)
        {
            method.IsAbstract.Should().BeTrue($"IOutboxRepository.{method.Name} must be explicitly implemented by every storage provider in v5.0");
        }
    }

    [Fact]
    public async Task MarkAsFailedAsync_SingleMessageExtension_ForwardsZeroAllocationWrapperToRepository()
    {
        var repo = Substitute.For<IOutboxRepository>();
        var msg = new OutboxMessage(
            Guid.NewGuid(),
            "order.failed",
            new byte[] { 1 },
            null,
            null,
            ReadOnlyMemory<byte>.Empty,
            DateTimeOffset.UtcNow,
            null,
            null,
            OutboxMessageStatus.InFlight,
            0,
            null)
        {
            FencingToken = 5,
        };

        await repo.MarkAsFailedAsync(msg, "sanitized-err", isDeadLetter: true);

        await repo.Received(1).MarkAsFailedAsync(
            Arg.Is<IReadOnlyList<OutboxMessage>>(list => list.Count == 1 && list[0].Id == msg.Id && list[0].FencingToken == 5),
            "sanitized-err",
            true,
            Arg.Any<CancellationToken>());
    }
}
