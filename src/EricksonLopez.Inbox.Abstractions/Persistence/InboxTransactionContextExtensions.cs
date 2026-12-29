// Copyright © Erickson Lopez. MIT License.
using System.Data.Common;

namespace EricksonLopez.Inbox.Persistence;

/// <summary>
/// Provides ergonomic extension methods for wrapping ADO.NET transactions into <see cref="IInboxTransactionContext"/>.
/// </summary>
public static class InboxTransactionContextExtensions
{
    /// <summary>
    /// Wraps an active <see cref="DbTransaction"/> into a <see cref="DbInboxTransactionContext"/>.
    /// </summary>
    /// <param name="transaction">The active relational transaction.</param>
    /// <returns>A <see cref="DbInboxTransactionContext"/> bound to <paramref name="transaction"/>.</returns>
    /// <exception cref="System.ArgumentNullException"><paramref name="transaction"/> is <see langword="null"/>.</exception>
    /// <exception cref="System.InvalidOperationException"><paramref name="transaction"/> has no associated connection (already committed, rolled back, or disposed).</exception>
    public static DbInboxTransactionContext ToInboxContext(this DbTransaction transaction) => new(transaction);
}
