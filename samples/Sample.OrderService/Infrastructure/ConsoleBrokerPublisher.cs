// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using Microsoft.Extensions.Logging;

namespace Sample.OrderService.Infrastructure;

public sealed class ConsoleBrokerPublisher : IBrokerPublisher
{
    private readonly ILogger<ConsoleBrokerPublisher> _logger;

    public ConsoleBrokerPublisher(ILogger<ConsoleBrokerPublisher> logger)
    {
        _logger = logger;
    }

    public string BrokerSystemName => "console";

    public ValueTask<DispatchResult> PublishAsync<T>(MessageEnvelope<T> message, DispatchContext context) where T : notnull
    {
        _logger.LogInformation(
            "[BROKER-PUBLISH-TYPED] Type={MessageType} CorrelationId={CorrelationId}",
            message.Metadata.MessageType,
            message.Metadata.CorrelationId);

        return ValueTask.FromResult(DispatchResult.Ok());
    }

    public ValueTask<IReadOnlyList<DispatchResult>> PublishBatchAsync<T>(IReadOnlyList<MessageEnvelope<T>> messages, DispatchContext context) where T : notnull
    {
        var results = new List<DispatchResult>(messages.Count);
        foreach (var msg in messages)
        {
            _logger.LogInformation("[BROKER-PUBLISH-BATCH] Type={MessageType}", msg.Metadata.MessageType);
            results.Add(DispatchResult.Ok());
        }

        return ValueTask.FromResult<IReadOnlyList<DispatchResult>>(results);
    }

    public ValueTask<DispatchResult> PublishRawAsync(OutboxMessage message, OutboxMessageMetadata metadata, DispatchContext context)
    {
        var payload = System.Text.Encoding.UTF8.GetString(message.Payload.Span);
        _logger.LogInformation(
            "[BROKER-PUBLISH-RAW] Type={MessageType} Id={MessageId} PayloadLength={PayloadLength} CreatedAt={CreatedAt}",
            message.MessageType,
            message.Id,
            payload.Length,
            message.CreatedAt);

        return ValueTask.FromResult(DispatchResult.Ok());
    }
}
