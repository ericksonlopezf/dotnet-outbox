// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Outbox;

/// <summary>
/// Provides well-known string constants for the EricksonLopez.Outbox library.
/// </summary>
public static class OutboxConstants
{
    /// <summary>
    /// Defines the reserved logical identifier representing the outbox dispatcher worker.
    /// </summary>
    public const string DispatcherConsumerId = "outbox-dispatcher";
}
