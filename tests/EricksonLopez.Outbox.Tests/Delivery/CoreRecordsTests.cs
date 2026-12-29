// Copyright © Erickson Lopez. MIT License.
using System;
using System.Text;
using AwesomeAssertions;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.MultiTenancy;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Delivery;

public class CoreRecordsTests
{
    [Fact]
    public void DeadLetterMessage_FromOutboxMessage_Should_Map_Fields_Correctly()
    {
        var original = new OutboxMessage(
            Id: Guid.NewGuid(),
            MessageType: "TestMessage",
            Payload: Encoding.UTF8.GetBytes("test"),
            CorrelationId: "corr-1",
            CausationId: "caus-1",
            Headers: Encoding.UTF8.GetBytes("{}"),
            CreatedAt: DateTimeOffset.UtcNow,
            ProcessedAt: null,
            DeliverAt: null,
            Status: OutboxMessageStatus.Failed,
            RetryCount: 0,
            Error: null);

        var deadLetter = DeadLetterMessage.FromOutboxMessage(original, 5, "Exhausted", "Some error");

        deadLetter.Id.Should().NotBeEmpty();
        deadLetter.Id.Should().NotBe(original.Id);
        deadLetter.OriginalMessageId.Should().Be(original.Id);
        deadLetter.MessageType.Should().Be(original.MessageType);
        deadLetter.Payload.ToArray().Should().BeEquivalentTo(original.Payload.ToArray());
        deadLetter.CorrelationId.Should().Be(original.CorrelationId);
        deadLetter.CausationId.Should().Be(original.CausationId);
        deadLetter.Headers.ToArray().Should().BeEquivalentTo(original.Headers.ToArray());
        deadLetter.CreatedAt.Should().Be(original.CreatedAt);
        deadLetter.DeadLetteredAt.Should().BeCloseTo(DateTimeOffset.UtcNow, TimeSpan.FromSeconds(5));
        deadLetter.RetryCount.Should().Be(5);
        deadLetter.Reason.Should().Be("Exhausted");
        deadLetter.LastError.Should().Be("Some error");
    }

    [Fact]
    public void MessageMetadata_GetValue_Should_Return_Correct_Value_When_Exists()
    {
        var entries = new[]
        {
            new MetadataEntry("ZKey", "ZValue"),
            new MetadataEntry("AKey", "AValue"),
            new MetadataEntry("MKey", "MValue")
        };

        var metadata = new OutboxMessageMetadata("corr-1", "caus-1", "type-1", entries);

        metadata.CorrelationId.Should().Be("corr-1");
        metadata.CausationId.Should().Be("caus-1");
        metadata.MessageType.Should().Be("type-1");

        metadata.GetValue("AKey").Should().Be("AValue");
        metadata.GetValue("MKey").Should().Be("MValue");
        metadata.GetValue("ZKey").Should().Be("ZValue");
    }

    [Fact]
    public void MessageMetadata_GetValue_Should_Return_Null_When_Not_Exists_Or_Empty()
    {
        var metadata = new OutboxMessageMetadata("corr-1", "caus-1", "type-1");

        metadata.GetValue("AnyKey").Should().BeNull();
        metadata.Entries.Length.Should().Be(0);

        var metadataWithEntries = new OutboxMessageMetadata("corr-1", "caus-1", "type-1", new[] { new MetadataEntry("A", "B") });
        metadataWithEntries.GetValue("MissingKey").Should().BeNull();
    }

    [Fact]
    public void DispatchContext_ResolveDestination_AppliesTenantRouterWhenConfigured()
    {
        var router = Substitute.For<ITenantBrokerRouter>();
        router.ResolveDestination("tenant-a", "orders", "order.created").Returns("tenant-a.orders");

        var ctxWithRouter = new DispatchContext(default, 1, router);
        ctxWithRouter.ResolveDestination("tenant-a", "orders", "order.created").Should().Be("tenant-a.orders");

        var ctxWithoutRouter = new DispatchContext(default, 1);
        ctxWithoutRouter.ResolveDestination("tenant-a", "orders", "order.created").Should().Be("orders");
    }

    [Fact]
    public void CoreRecords_Equality_And_HashCode_Coverage()
    {
        var headers = Encoding.UTF8.GetBytes("{}");
        var msg1 = new OutboxMessage(Guid.Parse("00000000-0000-0000-0000-000000000001"), "T1", default, null, null, headers, DateTimeOffset.MinValue, null, null, 0, 0, null) { FencingToken = 7 };
        var msg2 = new OutboxMessage(Guid.Parse("00000000-0000-0000-0000-000000000001"), "T1", default, null, null, headers, DateTimeOffset.MinValue, null, null, 0, 0, null) { FencingToken = 7 };
        var msgDifferentFence = msg1 with { FencingToken = 8 };
        var msg3 = new OutboxMessage(Guid.Parse("00000000-0000-0000-0000-000000000002"), "T2", default, null, null, headers, DateTimeOffset.MinValue, null, null, 0, 0, null);

        msg1.Equals(msg2).Should().BeTrue();
        msg1.Equals((object)msg2).Should().BeTrue();
        msg1.Equals(msgDifferentFence).Should().BeFalse();
        msg1.Equals(msg3).Should().BeFalse();
        msg1.Equals((object)msg3).Should().BeFalse();

        (msg1 == msg2).Should().BeTrue();
        (msg1 != msg2).Should().BeFalse();
        (msg1 == msgDifferentFence).Should().BeFalse();
        (msg1 == msg3).Should().BeFalse();
        (msg1 != msg3).Should().BeTrue();

        msg1.GetHashCode().Should().Be(msg2.GetHashCode());
        msg1.GetHashCode().Should().NotBe(msgDifferentFence.GetHashCode());
        msg1.ToString().Should().NotBeNullOrWhiteSpace();

        var d1 = new DeadLetterMessage(msg1.Id, msg1.Id, "T", default, null, null, headers, DateTimeOffset.MinValue, DateTimeOffset.MinValue, 0, "R", null);
        var d2 = new DeadLetterMessage(msg1.Id, msg1.Id, "T", default, null, null, headers, DateTimeOffset.MinValue, DateTimeOffset.MinValue, 0, "R", null);
        (d1 == d2).Should().BeTrue();
        (d1 != d2).Should().BeFalse();
        d1.Equals(d2).Should().BeTrue();
        d1.Equals((object)d2).Should().BeTrue();
        d1.GetHashCode().Should().Be(d2.GetHashCode());
        d1.ToString().Should().NotBeNullOrWhiteSpace();

        var dc1 = new DispatchContext(default, 1);
        var dc2 = new DispatchContext(default, 1);
        dc1.Equals(dc2).Should().BeTrue();
        dc1.Equals((object)dc2).Should().BeTrue();
        dc1.GetHashCode().Should().Be(dc2.GetHashCode());
        dc1.ToString().Should().NotBeNullOrWhiteSpace();

        var dr1 = DispatchResult.Ok();
        var dr2 = new DispatchResult(true, false, null, false);
        (dr1 == dr2).Should().BeTrue();
        (dr1 != dr2).Should().BeFalse();
        dr1.Equals(dr2).Should().BeTrue();
        dr1.Equals((object)dr2).Should().BeTrue();
        dr1.GetHashCode().Should().Be(dr2.GetHashCode());
        dr1.ToString().Should().NotBeNullOrWhiteSpace();

        DispatchResult.FailAndRetry(new InvalidOperationException()).ShouldRetry.Should().BeTrue();
        DispatchResult.FailFatal(new InvalidOperationException()).ShouldRetry.Should().BeFalse();

        var me1 = new MessageEnvelope<string>("test", new OutboxMessageMetadata());
        var me2 = new MessageEnvelope<string>("test", new OutboxMessageMetadata());
        (me1 == me2).Should().BeTrue();
        (me1 != me2).Should().BeFalse();
        me1.Equals(me2).Should().BeTrue();
        me1.Equals((object)me2).Should().BeTrue();
        me1.GetHashCode().Should().Be(me2.GetHashCode());
        me1.ToString().Should().NotBeNullOrWhiteSpace();

        var mde1 = new MetadataEntry("k", "v");
        var mde2 = new MetadataEntry("k", "v");
        (mde1 == mde2).Should().BeTrue();
        (mde1 != mde2).Should().BeFalse();
        mde1.Equals(mde2).Should().BeTrue();
        mde1.Equals((object)mde2).Should().BeTrue();
        mde1.GetHashCode().Should().Be(mde2.GetHashCode());
        mde1.ToString().Should().NotBeNullOrWhiteSpace();
    }
}
