// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Inbox;

/// <summary>
/// Specifies the outcome of an atomic two-phase inbox claim attempt.
/// </summary>
public enum InboxClaimResult
{
    /// <summary>
    /// Specifies that the message was newly claimed (or reclaimed after an expired lease) by the current worker, which must now execute the handler.
    /// </summary>
    Claimed = 0,

    /// <summary>
    /// Specifies that another worker currently holds an active, non-expired <see cref="InboxEntryStatus.InProgress"/> lease for this message and consumer.
    /// </summary>
    AlreadyInProgress = 1,

    /// <summary>
    /// Specifies that the message has already reached <see cref="InboxEntryStatus.Completed"/> for this consumer and must be skipped as a duplicate.
    /// </summary>
    AlreadyCompleted = 2,
}
