// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using EricksonLopez.Outbox.Persistence;

namespace EricksonLopez.Outbox.MultiTenancy;

/// <summary>
/// Provides a thread-safe <see cref="AsyncLocal{T}"/> implementation of <see cref="IOutboxDispatchContextAccessor"/>
/// exposing rehydrated <c>(TenantId, CompanyId, ExecutionPlane)</c> per dispatched message.
/// </summary>
public sealed class AmbientOutboxDispatchContextAccessor : IOutboxDispatchContextAccessor
{
    private static readonly AsyncLocal<ScopeNode?> CurrentNode = new();

    /// <inheritdoc/>
    public OutboxDispatchTenantContext? Current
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
    public IDisposable BeginScope(OutboxDispatchTenantContext context)
    {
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

    private sealed class ScopeNode(OutboxDispatchTenantContext context, ScopeNode? parent)
    {
        public OutboxDispatchTenantContext Context { get; } = context;
        public ScopeNode? Parent { get; } = parent;
        public volatile bool IsDisposed;
    }
}
