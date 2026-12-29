// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Inbox;

/// <summary>
/// Specifies the lifecycle state of a consumer inbox deduplication entry.
/// </summary>
public enum InboxEntryStatus : short
{
    /// <summary>
    /// Specifies that the message has been claimed by an active consumer worker and is currently executing within its lease window.
    /// </summary>
    InProgress = 0,

    /// <summary>
    /// Specifies that the message handler completed successfully and the deduplication record is finalized until expiration.
    /// </summary>
    Completed = 1,
}
