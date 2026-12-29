// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Inbox;

/// <summary>
/// Marks a consumer class or handler method as an idempotent Inbox consumer.
/// </summary>
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Method, Inherited = false, AllowMultiple = false)]
public sealed class InboxConsumerAttribute : Attribute
{
    /// <summary>
    /// Gets the optional event alias that this consumer subscribes to.
    /// </summary>
    public string EventAlias { get; }

    /// <summary>
    /// Gets or sets the optional expiration time in minutes for idempotency records tracked by this consumer.
    /// </summary>
    /// <value>
    /// The maximum retention duration in minutes, or <c>0</c> or negative to apply the default retention period. The default value is <c>0</c>.
    /// </value>
    public int MaxAgeMinutes { get; set; }

    /// <summary>
    /// Initializes a new instance of the <see cref="InboxConsumerAttribute"/> class for a consumer type or method.
    /// </summary>
    public InboxConsumerAttribute()
    {
        EventAlias = string.Empty;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="InboxConsumerAttribute"/> class for a specific event alias.
    /// </summary>
    /// <param name="eventAlias">The stable string alias identifying the event type this consumer handles.</param>
    /// <exception cref="ArgumentException"><paramref name="eventAlias"/> is <see langword="null"/> or white space.</exception>
    public InboxConsumerAttribute(string eventAlias)
    {
        if (string.IsNullOrWhiteSpace(eventAlias))
        {
            throw new ArgumentException("The event alias cannot be null or empty.", nameof(eventAlias));
        }

        EventAlias = eventAlias;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="InboxConsumerAttribute"/> class with a specific retention max age.
    /// </summary>
    /// <param name="eventAlias">The stable string alias identifying the event type this consumer handles.</param>
    /// <param name="maxAgeMinutes">The maximum retention duration in minutes for deduplication records.</param>
    /// <exception cref="ArgumentException"><paramref name="eventAlias"/> is <see langword="null"/> or white space.</exception>
    public InboxConsumerAttribute(string eventAlias, int maxAgeMinutes)
        : this(eventAlias)
    {
        MaxAgeMinutes = maxAgeMinutes;
    }
}
