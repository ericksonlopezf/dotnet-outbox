// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Outbox;

/// <summary>
/// Represents the rehydrated multi-plane tenant and company identity extracted from an outbox message during background dispatch.
/// </summary>
/// <param name="TenantId">The rehydrated tenant identifier, or <see langword="null"/> for control-plane messages.</param>
/// <param name="CompanyId">The rehydrated holding company / organization unit identifier, or <see langword="null"/> when unassigned.</param>
/// <param name="ExecutionPlane">The resolved execution plane wire code (<c>TENANT</c> or <c>CONTROL</c>).</param>
public readonly record struct OutboxDispatchTenantContext(
    string? TenantId,
    string? CompanyId,
    string ExecutionPlane)
{
    /// <summary>
    /// Gets a value indicating whether either <see cref="TenantId"/> or <see cref="CompanyId"/> carries a non-empty tenant/company scope.
    /// </summary>
    public bool HasTenantOrCompanyScope =>
        !string.IsNullOrWhiteSpace(TenantId) || !string.IsNullOrWhiteSpace(CompanyId);
}
