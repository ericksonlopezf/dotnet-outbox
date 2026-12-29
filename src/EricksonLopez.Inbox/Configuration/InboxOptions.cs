// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Inbox.Configuration;

/// <summary>
/// Represents configuration options for the Inbox idempotency and deduplication engine.
/// </summary>
public sealed class InboxOptions
{
    private TimeSpan _claimLeaseDuration = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Gets or sets the duration after which completed inbox records become eligible for cleanup.
    /// </summary>
    /// <value>
    /// A <see cref="TimeSpan"/> specifying the retention duration. The default value is <c>7</c> days (<c>TimeSpan.FromDays(7)</c>).
    /// </value>
    public TimeSpan RetentionPeriod { get; set; } = TimeSpan.FromDays(7);

    /// <summary>
    /// Gets or sets the interval between background cleanup sweeps.
    /// </summary>
    /// <value>
    /// A <see cref="TimeSpan"/> specifying the sweep interval. The default value is <c>1</c> hour (<c>TimeSpan.FromHours(1)</c>).
    /// </value>
    public TimeSpan CleanupInterval { get; set; } = TimeSpan.FromHours(1);

    /// <summary>
    /// Gets or sets a value indicating whether the background cleanup service is automatically registered and active.
    /// </summary>
    /// <value>
    /// <see langword="true"/> to run periodic background cleanup sweeps; otherwise, <see langword="false"/>. The default value is <see langword="true"/>.
    /// </value>
    public bool EnableAutomaticCleanup { get; set; } = true;

    /// <summary>
    /// Gets or sets the lease duration granted to an in-progress consumer claim before another worker can reclaim an expired lease.
    /// </summary>
    /// <value>
    /// A positive <see cref="TimeSpan"/> specifying the claim lease duration. The default value is <c>5</c> minutes (<c>TimeSpan.FromMinutes(5)</c>).
    /// </value>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="value"/> is less than or equal to <see cref="TimeSpan.Zero"/>.</exception>
    public TimeSpan ClaimLeaseDuration
    {
        get => _claimLeaseDuration;
        set
        {
            if (value <= TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(nameof(value), value, "ClaimLeaseDuration must be strictly greater than TimeSpan.Zero.");
            }

            _claimLeaseDuration = value;
        }
    }
}
