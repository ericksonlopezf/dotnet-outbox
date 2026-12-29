// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Amazon.SQS;
using Amazon.SQS.Model;
using AwesomeAssertions;
using EricksonLopez.Outbox.Brokers.AwsSqs;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Outbox.Brokers.AwsSqs.Tests;

public sealed class ForensicSqsRegressionTests
{
    [Fact]
    public async Task PublishRawAsync_OnFifoQueue_SetsMessageGroupIdAndDeduplicationIdAndSystemName()
    {
        var sqs = Substitute.For<IAmazonSQS>();
        SendMessageRequest? captured = null;
        sqs.SendMessageAsync(Arg.Any<SendMessageRequest>(), Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                captured = ci.ArgAt<SendMessageRequest>(0);
                return Task.FromResult(new SendMessageResponse { MessageId = "sqs-1" });
            });

        var publisher = new AwsSqsBrokerPublisher(sqs, "https://sqs.us-east-1.amazonaws.com/123456789012/orders.fifo");
        ((IBrokerPublisher)publisher).BrokerSystemName.Should().Be("aws_sqs");

        var msgId = Guid.NewGuid();
        var msg = new OutboxMessage(
            msgId, "order.created.v1", Encoding.UTF8.GetBytes("{\"id\":1}"),
            "order-aggregate-42", "cmd-1", Encoding.UTF8.GetBytes("{}"),
            DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.InFlight, 0, null);
        var meta = new OutboxMessageMetadata("order-aggregate-42", "cmd-1", "order.created.v1", ReadOnlyMemory<MetadataEntry>.Empty);

        var result = await publisher.PublishRawAsync(msg, meta, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        captured.Should().NotBeNull();
        captured!.MessageGroupId.Should().Be("order-aggregate-42");
        captured.MessageDeduplicationId.Should().Be(msgId.ToString());
    }
}
