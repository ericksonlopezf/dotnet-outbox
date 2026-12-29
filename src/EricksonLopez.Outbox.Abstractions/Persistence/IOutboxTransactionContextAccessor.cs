// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data.Common;

namespace EricksonLopez.Outbox.Persistence;

/// <summary>
/// Defines ambient <c>AsyncLocal</c> access to the active uncommitted <see cref="IOutboxTransactionContext"/>
/// during pre-commit domain event and command execution.
/// </summary>
public interface IOutboxTransactionContextAccessor
{
    /// <summary>
    /// Gets the ambient active transaction context for the current asynchronous execution flow, or <see langword="null"/> if none is active.
    /// </summary>
    IOutboxTransactionContext? Current { get; }

    /// <summary>
    /// Pushes an active <see cref="IOutboxTransactionContext"/> onto the ambient asynchronous flow and restores the prior context on disposal.
    /// </summary>
    /// <param name="context">The active transaction context.</param>
    /// <returns>An <see cref="IDisposable"/> scope handle.</returns>
    IDisposable BeginScope(IOutboxTransactionContext context);

    /// <summary>
    /// Pushes an active <see cref="DbConnection"/> and <see cref="DbTransaction"/> onto the ambient asynchronous flow and restores the prior context on disposal.
    /// </summary>
    /// <param name="connection">The open database connection.</param>
    /// <param name="transaction">The active uncommitted database transaction.</param>
    /// <returns>An <see cref="IDisposable"/> scope handle.</returns>
    IDisposable BeginScope(DbConnection connection, DbTransaction transaction);
}
