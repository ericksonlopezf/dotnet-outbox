// Copyright © Erickson Lopez. MIT License.
using System.Data.Common;

namespace EricksonLopez.Inbox.Persistence;

/// <summary>
/// Represents a relational ADO.NET <see cref="DbConnection"/> and <see cref="DbTransaction"/> context for <see cref="IInboxStore"/>.
/// </summary>
public interface IRelationalInboxTransactionContext : IInboxTransactionContext
{
    /// <summary>
    /// Gets the active relational <see cref="DbConnection"/>.
    /// </summary>
    new DbConnection Connection { get; }

    /// <summary>
    /// Gets the active relational <see cref="DbTransaction"/>.
    /// </summary>
    new DbTransaction Transaction { get; }
}
