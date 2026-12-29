// Copyright © Erickson Lopez. MIT License.
using System;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Outbox.Aspire;

/// <summary>
/// Provides extension methods for integrating the outbox engine with .NET Aspire host applications.
/// </summary>
public static class OutboxAspireExtensions
{
    private static readonly string[] OutboxHealthTags = ["ready", "outbox"];

    /// <summary>
    /// Registers EricksonLopez.Outbox core and diagnostics services into the .NET Aspire host builder
    /// along with a readiness-scoped (<c>"ready"</c>) <see cref="OutboxHealthCheck"/>.
    /// </summary>
    /// <remarks>
    /// The health check is tagged exclusively with <c>"ready"</c> and <c>"outbox"</c> (omitting <c>"live"</c>)
    /// so transient database connectivity blips remove the pod from readiness load balancing without triggering
    /// Kubernetes liveness <c>CrashLoopBackOff</c> restarts.
    /// </remarks>
    /// <param name="builder">The Aspire host application builder.</param>
    /// <param name="configure">Configuration delegate for outbox options.</param>
    /// <returns>The host application builder for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="builder"/> is <see langword="null"/>.</exception>
    public static IHostApplicationBuilder AddOutbox(
        this IHostApplicationBuilder builder,
        Action<OutboxOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);

        builder.Services.AddOutbox(configure ?? (_ => { }));

        builder.Services.AddHealthChecks();
        builder.Services.AddOptions<HealthCheckServiceOptions>()
            .Configure(static opts =>
            {
                foreach (var existing in opts.Registrations)
                {
                    if (string.Equals(existing.Name, "outbox", StringComparison.Ordinal))
                    {
                        return;
                    }
                }

                opts.Registrations.Add(new HealthCheckRegistration(
                    "outbox",
                    static sp => new OutboxHealthCheck(
                        sp,
                        sp.GetRequiredService<IOutboxRepository>(),
                        sp.GetRequiredService<IOptions<OutboxHealthCheckOptions>>()),
                    HealthStatus.Unhealthy,
                    OutboxHealthTags));
            });

        return builder;
    }
}
