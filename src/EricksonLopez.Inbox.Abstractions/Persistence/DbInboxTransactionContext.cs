// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data.Common;

namespace EricksonLopez.Inbox.Persistence;

/// <summary>
/// Wraps an active ADO.NET <see cref="DbConnection"/> and <see cref="DbTransaction"/> for atomic <see cref="IInboxStore"/> operations.
/// </summary>
public sealed class DbInboxTransactionContext : IRelationalInboxTransactionContext
{
    /// <inheritdoc/>
    public DbConnection Connection { get; }

    /// <inheritdoc/>
    public DbTransaction Transaction { get; }

    object? IInboxTransactionContext.Connection => Connection;

    object? IInboxTransactionContext.Transaction => Transaction;

    /// <summary>
    /// Initializes a new instance of the <see cref="DbInboxTransactionContext"/> class.
    /// </summary>
    /// <param name="connection">The active database connection.</param>
    /// <param name="transaction">The active database transaction.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connection"/> or <paramref name="transaction"/> is <see langword="null"/>.</exception>
    public DbInboxTransactionContext(DbConnection connection, DbTransaction transaction)
    {
        Connection = connection ?? throw new ArgumentNullException(nameof(connection));
        Transaction = transaction ?? throw new ArgumentNullException(nameof(transaction));
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="DbInboxTransactionContext"/> class from an active <see cref="DbTransaction"/>.
    /// </summary>
    /// <param name="transaction">The active database transaction whose <see cref="DbTransaction.Connection"/> is open.</param>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="transaction"/> has no associated connection (already committed or rolled back).</exception>
    public DbInboxTransactionContext(DbTransaction transaction)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        Connection = transaction.Connection ?? throw new InvalidOperationException("The provided DbTransaction has no active DbConnection (it may have already completed or been disposed).");
        Transaction = transaction;
    }
}
