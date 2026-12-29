// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Outbox;

/// <summary>
/// Defines the accessor contract for the rehydrated <see cref="OutboxDispatchTenantContext"/> (<c>TenantId</c>, <c>CompanyId</c>, <c>ExecutionPlane</c>)
/// of the outbox message currently executing on the background dispatch pipeline.
/// </summary>
public interface IOutboxDispatchContextAccessor
{
    /// <summary>
    /// Gets the ambient dispatch tenant context for the currently executing outbox message, or <see langword="null"/> outside dispatch.
    /// </summary>
    OutboxDispatchTenantContext? Current { get; }

    /// <summary>
    /// Establishes an ambient <see cref="OutboxDispatchTenantContext"/> scope for the current asynchronous flow.
    /// </summary>
    /// <param name="context">The rehydrated dispatch tenant context.</param>
    /// <returns>An <see cref="IDisposable"/> token that restores the previous context on disposal.</returns>
    IDisposable BeginScope(OutboxDispatchTenantContext context);
}
