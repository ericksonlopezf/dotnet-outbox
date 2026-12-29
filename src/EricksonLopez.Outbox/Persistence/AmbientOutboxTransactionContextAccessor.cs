// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data.Common;
using System.Threading;

namespace EricksonLopez.Outbox.Persistence;

/// <summary>
/// Provides a thread-safe <see cref="AsyncLocal{T}"/> implementation of <see cref="IOutboxTransactionContextAccessor"/>
/// for propagating active pre-commit database transactions across asynchronous flows.
/// </summary>
public sealed class AmbientOutboxTransactionContextAccessor : IOutboxTransactionContextAccessor
{
    private static readonly AsyncLocal<ScopeNode?> CurrentNode = new();

    /// <inheritdoc/>
    public IOutboxTransactionContext? Current
    {
        get
        {
            var node = CurrentNode.Value;
            while (node is { IsDisposed: true })
            {
                node = node.Parent;
            }

            return node?.Context;
        }
    }

    /// <inheritdoc/>
    public IDisposable BeginScope(IOutboxTransactionContext context)
    {
        ArgumentNullException.ThrowIfNull(context);

        var parent = CurrentNode.Value;
        while (parent is { IsDisposed: true })
        {
            parent = parent.Parent;
        }

        var node = new ScopeNode(context, parent);
        CurrentNode.Value = node;

        return new AmbientOutboxScopeToken(() =>
        {
            node.IsDisposed = true;
            if (ReferenceEquals(CurrentNode.Value, node))
            {
                var next = node.Parent;
                while (next is { IsDisposed: true })
                {
                    next = next.Parent;
                }

                CurrentNode.Value = next;
            }
        });
    }

    /// <inheritdoc/>
    public IDisposable BeginScope(DbConnection connection, DbTransaction transaction)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        return BeginScope(new OutboxTransactionContext(connection, transaction));
    }

    private sealed class ScopeNode(IOutboxTransactionContext context, ScopeNode? parent)
    {
        public IOutboxTransactionContext Context { get; } = context;
        public ScopeNode? Parent { get; } = parent;
        public volatile bool IsDisposed;
    }
}
