// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Outbox;

/// <summary>
/// Represents configuration options for <see cref="EricksonLopez.Outbox.Hosting.OutboxCleanupService"/>.
/// </summary>
public sealed class OutboxCleanupOptions
{
    /// <summary>
    /// Gets or sets a value indicating whether the background cleanup service is enabled.
    /// </summary>
    /// <value>
    /// <see langword="true"/> to enable periodic cleanup sweeps; otherwise, <see langword="false"/>. The default value is <see langword="false"/> (opt-in).
    /// </value>
    public bool Enabled { get; set; }

    /// <summary>
    /// Gets or sets the retention duration for dispatched outbox messages prior to <c>UtcNow - RetentionPeriod</c>.
    /// </summary>
    /// <value>
    /// A <see cref="TimeSpan"/> specifying the retention duration. The default value is <c>7</c> days (<c>TimeSpan.FromDays(7)</c>).
    /// </value>
    public TimeSpan RetentionPeriod { get; set; } = TimeSpan.FromDays(7);

    /// <summary>
    /// Gets or sets the interval between successive cleanup execution passes.
    /// </summary>
    /// <value>
    /// A <see cref="TimeSpan"/> specifying the sweep interval. The default value is <c>1</c> hour (<c>TimeSpan.FromHours(1)</c>).
    /// </value>
    public TimeSpan CleanupInterval { get; set; } = TimeSpan.FromHours(1);

    /// <summary>
    /// Gets or sets the maximum number of rows deleted in a single purge batch to avoid table lock escalation.
    /// </summary>
    /// <value>
    /// A positive integer specifying the batch size in rows. The default value is <c>1000</c>.
    /// </value>
    public int BatchSize { get; set; } = 1000;
}

