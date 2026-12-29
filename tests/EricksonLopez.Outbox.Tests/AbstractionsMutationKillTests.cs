// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox.Persistence;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Outbox.Tests;

public sealed class AbstractionsMutationKillTests
{
    [Fact]
    public void FromOutboxMessage_NullOriginal_ThrowsArgumentNullException()
    {
        Action act = () => DeadLetterMessage.FromOutboxMessage(null!, 1, "fatal");

        act.Should().Throw<ArgumentNullException>();
    }

    [Theory]
    [InlineData("tenant-1", null, true)]
    [InlineData(null, "company-1", true)]
    [InlineData("tenant-1", "company-1", true)]
    [InlineData(null, null, false)]
    [InlineData("", "", false)]
    [InlineData("   ", "   ", false)]
    public void HasTenantOrCompanyScope_VariousInputs_ReturnsExpected(string? tenantId, string? companyId, bool expected)
    {
        var context = new OutboxDispatchTenantContext(tenantId, companyId, "TENANT");

        context.HasTenantOrCompanyScope.Should().Be(expected);
    }

    [Fact]
    public void GetHashCode_DifferentTenantOrCompany_ProducesDistinctHashes()
    {
        var id = Guid.NewGuid();
        var created = DateTimeOffset.UtcNow;
        var baseMsg = new OutboxMessage(
            id,
            "order.created",
            ReadOnlyMemory<byte>.Empty,
            null,
            null,
            ReadOnlyMemory<byte>.Empty,
            created,
            null,
            null,
            OutboxMessageStatus.Pending,
            0,
            null)
        {
            TenantId = "tenant-a",
            CompanyId = "comp-a"
        };
        var diffTenant = baseMsg with { TenantId = "tenant-b" };
        var diffCompany = baseMsg with { CompanyId = "comp-b" };

        baseMsg.GetHashCode().Should().NotBe(diffTenant.GetHashCode());
        baseMsg.GetHashCode().Should().NotBe(diffCompany.GetHashCode());
    }

    [Fact]
    public async Task MarkAsFailedAsync_NullRepositoryOrMessage_ThrowsArgumentNullException()
    {
        IOutboxRepository? nullRepo = null;
        var repo = Substitute.For<IOutboxRepository>();
        var message = new OutboxMessage(
            Guid.NewGuid(),
            "order.created",
            ReadOnlyMemory<byte>.Empty,
            null,
            null,
            ReadOnlyMemory<byte>.Empty,
            DateTimeOffset.UtcNow,
            null,
            null,
            OutboxMessageStatus.Pending,
            0,
            null);

        Func<Task> actNullRepo = () => OutboxRepositoryExtensions.MarkAsFailedAsync(nullRepo!, message, "err").AsTask();
        Func<Task> actNullMsg = () => OutboxRepositoryExtensions.MarkAsFailedAsync(repo, null!, "err").AsTask();

        await actNullRepo.Should().ThrowAsync<ArgumentNullException>();
        await actNullMsg.Should().ThrowAsync<ArgumentNullException>();
    }
}
