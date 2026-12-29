// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Diagnostics;
using EricksonLopez.Outbox.Dispatcher;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Outbox.Hosting;

/// <summary>
/// Provides an ASP.NET Core Health Check implementation for the Outbox subsystem.
/// </summary>
/// <remarks>
/// <para>
/// This health check reports the current state of the dispatcher background service and the number
/// of pending messages in the outbox.
/// </para>
/// <para>
/// Health status logic:
/// </para>
/// <list type="bullet">
///   <item><term>Healthy</term><description>Dispatcher is running, and pending messages are less than or equal to <see cref="OutboxHealthCheckOptions.WarningThreshold"/>.</description></item>
///   <item><term>Degraded</term><description>Dispatcher is running, and pending messages reach or exceed <see cref="OutboxHealthCheckOptions.WarningThreshold"/>.</description></item>
///   <item><term>Unhealthy</term><description>Dispatcher is not running, or retrieving the pending count failed.</description></item>
/// </list>
/// <para>
/// Producer-only deployments: if no <see cref="OutboxDispatcherBackgroundService"/> is registered,
/// the health check assumes a producer-only pattern and reports <see cref="HealthStatus.Healthy"/>
/// with metadata indicating that no dispatcher is configured for the process.
/// </para>
/// </remarks>
[System.CLSCompliant(false)]

public sealed class OutboxHealthCheck : IHealthCheck
{
    private readonly IServiceProvider _serviceProvider;
    private readonly IOutboxRepository _repository;
    private readonly OutboxHealthCheckOptions _options;

    /// <summary>
    /// Initializes a new instance of the <see cref="OutboxHealthCheck"/> class.
    /// </summary>
    /// <param name="serviceProvider">The dependency injection container to optionally resolve the dispatcher.</param>
    /// <param name="repository">The repository used to query pending outbox messages.</param>
    /// <param name="options">The configured health check options, including warning thresholds.</param>
    public OutboxHealthCheck(
        IServiceProvider serviceProvider,
        IOutboxRepository repository,
        IOptions<OutboxHealthCheckOptions> options)
    {
        _serviceProvider = serviceProvider;
        _repository = repository;
        _options = options?.Value ?? new OutboxHealthCheckOptions();
    }

    /// <summary>
    /// Evaluates the health status of the outbox subsystem.
    /// </summary>
    /// <param name="context">The health check context.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the health check operation.</param>
    /// <returns>A task that represents the asynchronous health check operation, containing the <see cref="HealthCheckResult"/>.</returns>
    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        // -FIX: Optional resolution — supports producer-only deployments while resolving live singleton dispatcher.
        var dispatcher = _serviceProvider.GetService<OutboxDispatcherBackgroundService>();
        if (dispatcher is null)
        {
            foreach (var hosted in _serviceProvider.GetServices<IHostedService>())
            {
                if (hosted is OutboxDispatcherBackgroundService hostedDispatcher)
                {
                    dispatcher = hostedDispatcher;
                    break;
                }
            }
        }

        if (dispatcher == null)
        {
            // Only-producer pattern: no dispatcher registered — outbox is write-only from this process.
            // Report Healthy with informational data.
            return HealthCheckResult.Healthy(
                "Outbox is configured as producer-only (no dispatcher registered).",
                data: new Dictionary<string, object>
                {
                    ["dispatcher_state"] = "not_configured"
                });
        }

        if (!dispatcher.IsRunning)
        {
            return HealthCheckResult.Unhealthy(
                "Outbox dispatcher is not running.",
                data: new Dictionary<string, object>
                {
                    ["dispatcher_state"] = "stopped"
                });
        }

        long pendingCount;
        try
        {
            pendingCount = await _repository.GetPendingCountAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            var sanitizer = _serviceProvider.GetService<IErrorSanitizer>() ?? new DefaultErrorSanitizer();
            return HealthCheckResult.Unhealthy(
                "Failed to retrieve outbox pending message count.",
                exception: ex,
                data: new Dictionary<string, object>
                {
                    ["dispatcher_state"] = "running",
                    ["error"] = sanitizer.Sanitize(ex)
                });
        }

        var data = new Dictionary<string, object>
        {
            ["dispatcher_state"] = "running",
            ["pending_messages"] = pendingCount,
            ["warning_threshold"] = _options.WarningThreshold,
            ["storage_provider"] = _repository.GetType().Name
        };

        if (pendingCount >= _options.WarningThreshold)
        {
            return HealthCheckResult.Degraded(
                $"Outbox has {pendingCount} pending messages (threshold: {_options.WarningThreshold}).",
                data: data);
        }

        return HealthCheckResult.Healthy(
            $"Outbox dispatcher running. {pendingCount} pending messages.",
            data: data);
    }
}



