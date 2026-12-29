// Copyright © Erickson Lopez. MIT License.
using System;
using EricksonLopez.Outbox.Persistence;

namespace EricksonLopez.Outbox.Events;

/// <summary>
/// Bridges <see cref="IOutboxTransactionContextAccessor"/> to <see cref="IOutboxTransactionProvider"/> so ambient outbox transactions flow automatically into <see cref="OutboxEventPublisher"/>.
/// </summary>
public sealed class AmbientOutboxTransactionProvider : IOutboxTransactionProvider
{
    private readonly IOutboxTransactionContextAccessor? _accessor;

    /// <summary>
    /// Initializes a new instance of the <see cref="AmbientOutboxTransactionProvider"/> class.
    /// </summary>
    /// <param name="accessor">The ambient outbox transaction context accessor, if registered.</param>
    public AmbientOutboxTransactionProvider(IOutboxTransactionContextAccessor? accessor = null)
    {
        _accessor = accessor;
    }

    /// <inheritdoc/>
    public IOutboxTransactionContext? CurrentTransaction => _accessor?.Current;
}
