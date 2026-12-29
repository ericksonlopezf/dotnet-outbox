// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using EricksonLopez.Outbox.MultiTenancy;

namespace EricksonLopez.Outbox;

/// <summary>
/// Encapsulates contextual information for a message dispatch operation, including cancellation, retry attempt, and tenant destination routing.
/// </summary>
/// <remarks>
/// A <see langword="default"/> instance has <see cref="CancellationToken.None"/>, <see cref="Attempt"/> equal to <c>0</c>, and a <see langword="null"/> <see cref="TenantBrokerRouter"/>.
/// </remarks>
public readonly struct DispatchContext
{
    /// <summary>
    /// Gets the cancellation token used to signal that the dispatch operation should be aborted.
    /// </summary>
    public CancellationToken CancellationToken { get; }

    /// <summary>
    /// Gets the current attempt number for this specific dispatch operation.
    /// </summary>
    public int Attempt { get; }

    /// <summary>
    /// Gets the optional tenant broker router configured to isolate destination topics or queues per tenant.
    /// </summary>
    public ITenantBrokerRouter? TenantBrokerRouter { get; }

    /// <summary>
    /// Initializes a new instance of the <see cref="DispatchContext"/> struct.
    /// </summary>
    /// <param name="cancellationToken">The cancellation token for the operation.</param>
    /// <param name="attempt">The current attempt number.</param>
    /// <param name="tenantBrokerRouter">An optional tenant destination router.</param>
    public DispatchContext(
        CancellationToken cancellationToken,
        int attempt,
        ITenantBrokerRouter? tenantBrokerRouter = null)
    {
        CancellationToken = cancellationToken;
        Attempt = attempt;
        TenantBrokerRouter = tenantBrokerRouter;
    }

    /// <summary>
    /// Resolves the final broker destination (topic, exchange, stream, or queue URL) for the current message,
    /// applying <see cref="TenantBrokerRouter"/> when configured.
    /// </summary>
    /// <param name="tenantId">The optional tenant identifier associated with the message.</param>
    /// <param name="baseDestination">The base destination configured on the broker publisher or message headers.</param>
    /// <param name="messageType">The stable message type alias.</param>
    /// <returns>The resolved destination name.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="baseDestination"/> or <paramref name="messageType"/> is <see langword="null"/>.</exception>
    public string ResolveDestination(string? tenantId, string baseDestination, string messageType)
    {
        ArgumentNullException.ThrowIfNull(baseDestination);
        ArgumentNullException.ThrowIfNull(messageType);

        if (TenantBrokerRouter is null)
        {
            return baseDestination;
        }

        var resolved = TenantBrokerRouter.ResolveDestination(tenantId, baseDestination, messageType);
        return string.IsNullOrWhiteSpace(resolved) ? baseDestination : resolved;
    }
}
