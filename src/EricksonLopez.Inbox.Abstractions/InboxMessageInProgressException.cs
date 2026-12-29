// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Inbox;

/// <summary>
/// Represents the exception thrown when a concurrent duplicate delivery arrives while another consumer replica actively holds
/// a non-expired <see cref="InboxEntryStatus.InProgress"/> lease on the same message and consumer key.
/// </summary>
/// <remarks>
/// Throwing this exception causes message brokers to NACK/requeue the concurrent redelivery rather than
/// acknowledging it prematurely while the first execution could still fault.
/// </remarks>
public sealed class InboxMessageInProgressException : Exception
{
    /// <summary>
    /// Gets the unique message identifier currently being processed.
    /// </summary>
    public string MessageId { get; }

    /// <summary>
    /// Gets the logical consumer name currently processing the message.
    /// </summary>
    public string ConsumerName { get; }

    /// <summary>
    /// Initializes a new instance of the <see cref="InboxMessageInProgressException"/> class.
    /// </summary>
    /// <param name="messageId">The message identifier.</param>
    /// <param name="consumerName">The consumer name.</param>
    public InboxMessageInProgressException(string messageId, string consumerName)
        : base($"Message '{messageId}' is currently in progress for consumer '{consumerName}'.")
    {
        MessageId = messageId ?? string.Empty;
        ConsumerName = consumerName ?? string.Empty;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="InboxMessageInProgressException"/> class with a custom message and inner exception.
    /// </summary>
    /// <param name="messageId">The message identifier.</param>
    /// <param name="consumerName">The consumer name.</param>
    /// <param name="message">The error message.</param>
    /// <param name="innerException">The inner exception.</param>
    public InboxMessageInProgressException(string messageId, string consumerName, string message, Exception? innerException = null)
        : base(message, innerException)
    {
        MessageId = messageId ?? string.Empty;
        ConsumerName = consumerName ?? string.Empty;
    }
}
