// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Inbox.Persistence;

/// <summary>
/// Represents an active database transaction context shared between a consumer handler and <see cref="IInboxStore"/>.
/// </summary>
public interface IInboxTransactionContext
{
    /// <summary>
    /// Gets the underlying database connection or session object.
    /// </summary>
    object? Connection { get; }

    /// <summary>
    /// Gets the underlying active database transaction or session handle.
    /// </summary>
    object? Transaction { get; }
}
