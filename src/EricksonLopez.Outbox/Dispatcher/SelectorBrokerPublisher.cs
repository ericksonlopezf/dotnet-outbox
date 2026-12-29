// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading.Tasks;

namespace EricksonLopez.Outbox.Dispatcher;

/// <summary>
/// Adapter <see cref="IBrokerPublisher"/> that delegates publishing to an <see cref="IBrokerSelector"/> when only message-type routes are configured.
/// </summary>
internal sealed class SelectorBrokerPublisher : IBrokerPublisher
{
    private readonly IBrokerSelector _selector;

    public SelectorBrokerPublisher(IBrokerSelector selector)
    {
        _selector = selector ?? throw new ArgumentNullException(nameof(selector));
    }

    public ValueTask<DispatchResult> PublishRawAsync(
        OutboxMessage message,
        OutboxMessageMetadata metadata,
        DispatchContext context)
    {
        var publisher = _selector.GetPublisher(message);
        return publisher.PublishRawAsync(message, metadata, context);
    }
}
