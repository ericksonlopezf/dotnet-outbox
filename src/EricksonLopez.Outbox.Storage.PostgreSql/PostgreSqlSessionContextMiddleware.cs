// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Pipeline;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Outbox.Storage.PostgreSql;

/// <summary>
/// Pipeline middleware that rehydrates <see cref="OutboxDispatchTenantContext"/> (<c>TenantId</c>, <c>CompanyId</c>, <c>ExecutionPlane</c>)
/// per message into <see cref="IOutboxDispatchContextAccessor"/> and optional <see cref="PostgreSqlStorageOptions.PerMessageDispatchScopeCallback"/>
/// prior to background message dispatch.
/// </summary>
/// <remarks>
/// Downstream database operations inside consumer/publisher pipelines must apply the rehydrated <see cref="OutboxDispatchTenantContext"/>
/// onto their own open <see cref="Npgsql.NpgsqlConnection"/> and active <see cref="Npgsql.NpgsqlTransaction"/> via
/// <see cref="PostgreSqlSessionContext.ApplyDispatchContextAsync"/> when <see cref="PostgreSqlStorageOptions.SessionContextIsLocal"/> is <see langword="true"/>.
/// </remarks>
public sealed class PostgreSqlSessionContextMiddleware : IOutboxMiddleware
{
    private readonly IPostgreSqlSessionContext _sessionContext;
    private readonly PostgreSqlStorageOptions _options;
    private readonly ILogger<PostgreSqlSessionContextMiddleware> _logger;
    private readonly IOutboxDispatchContextAccessor? _dispatchContextAccessor;

    /// <summary>
    /// Initializes a new instance of the <see cref="PostgreSqlSessionContextMiddleware"/> class.
    /// </summary>
    /// <param name="sessionContext">The PostgreSQL session context service.</param>
    /// <param name="options">The PostgreSQL storage options.</param>
    /// <param name="logger">The middleware logger.</param>
    /// <param name="dispatchContextAccessor">Optional ambient dispatch context accessor.</param>
    /// <exception cref="ArgumentNullException"><paramref name="sessionContext"/> or <paramref name="logger"/> is <see langword="null"/>.</exception>
    public PostgreSqlSessionContextMiddleware(
        IPostgreSqlSessionContext sessionContext,
        IOptions<PostgreSqlStorageOptions> options,
        ILogger<PostgreSqlSessionContextMiddleware> logger,
        IOutboxDispatchContextAccessor? dispatchContextAccessor = null)
    {
        _sessionContext = sessionContext ?? throw new ArgumentNullException(nameof(sessionContext));
        _options = options?.Value ?? new PostgreSqlStorageOptions();
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _dispatchContextAccessor = dispatchContextAccessor;
    }

    /// <inheritdoc/>
    public async ValueTask<DispatchResult> InvokeAsync(
        OutboxMessage message,
        OutboxMessageMetadata metadata,
        OutboxPipelineDelegate next,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(next);

        if (!_options.EnableSessionContextPropagation)
        {
            return await next(message, metadata, cancellationToken).ConfigureAwait(false);
        }

        var dispatchContext = ResolveDispatchContext(message, metadata);
        using var ambientScope = _dispatchContextAccessor?.BeginScope(dispatchContext);
        IDisposable? appScope = null;

        try
        {
            if (_options.PerMessageDispatchScopeCallback is not null)
            {
                appScope = await _options.PerMessageDispatchScopeCallback(
                    message,
                    metadata,
                    dispatchContext,
                    cancellationToken).ConfigureAwait(false);
            }

            var primaryScopeValue = dispatchContext.CompanyId ?? dispatchContext.TenantId;
            if (!string.IsNullOrWhiteSpace(primaryScopeValue))
            {
                if (!_options.SessionContextIsLocal)
                {
                    try
                    {
                        await _sessionContext.SetSessionContextAsync(
                            primaryScopeValue,
                            isLocal: false,
                            cancellationToken).ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(
                            ex,
                            "Failed to set PostgreSQL session context '{SettingName}' for message {MessageId}.",
                            _options.SessionContextSettingName,
                            message.Id);
                        throw;
                    }
                }

                _logger.LogDebug(
                    "PostgreSQL dispatch context '{SettingName}' rehydrated (Tenant='{TenantId}', Company='{CompanyId}', Plane='{ExecutionPlane}') for message {MessageId}.",
                    _options.SessionContextSettingName,
                    dispatchContext.TenantId,
                    dispatchContext.CompanyId,
                    dispatchContext.ExecutionPlane,
                    message.Id);
            }

            return await next(message, metadata, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            appScope?.Dispose();
        }
    }

    /// <summary>
    /// Extracts the normalized <see cref="OutboxDispatchTenantContext"/> (<c>TenantId</c>, <c>CompanyId</c>, <c>ExecutionPlane</c>)
    /// from an outbox message and its metadata headers.
    /// </summary>
    /// <param name="message">The outbox message being dispatched.</param>
    /// <param name="metadata">The extracted message metadata.</param>
    /// <returns>The normalized multi-plane dispatch context.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="message"/> is <see langword="null"/>.</exception>
    public static OutboxDispatchTenantContext ResolveDispatchContext(OutboxMessage message, OutboxMessageMetadata metadata)
    {
        ArgumentNullException.ThrowIfNull(message);

        string? tenantId = !string.IsNullOrWhiteSpace(message.TenantId) ? message.TenantId : null;
        string? companyId = !string.IsNullOrWhiteSpace(message.CompanyId) ? message.CompanyId : null;

        if (tenantId is null && !string.IsNullOrWhiteSpace(metadata.TenantId))
        {
            tenantId = metadata.TenantId;
        }

        if (companyId is null && !string.IsNullOrWhiteSpace(metadata.CompanyId))
        {
            companyId = metadata.CompanyId;
        }

        if (!metadata.Entries.IsEmpty)
        {
            var span = metadata.Entries.Span;
            for (int i = 0; i < span.Length; i++)
            {
                ref readonly var entry = ref span[i];
                if (tenantId is null &&
                    (string.Equals(entry.Key, "x-tenant-id", StringComparison.OrdinalIgnoreCase) ||
                     string.Equals(entry.Key, "tenant-id", StringComparison.OrdinalIgnoreCase)))
                {
                    tenantId = entry.Value;
                }
                else if (companyId is null &&
                         (string.Equals(entry.Key, "x-company-id", StringComparison.OrdinalIgnoreCase) ||
                          string.Equals(entry.Key, "company-id", StringComparison.OrdinalIgnoreCase) ||
                          string.Equals(entry.Key, "companyid", StringComparison.OrdinalIgnoreCase) ||
                          string.Equals(entry.Key, "app.current_company_id", StringComparison.OrdinalIgnoreCase)))
                {
                    companyId = entry.Value;
                }
            }
        }

        var plane = !string.IsNullOrWhiteSpace(tenantId) || !string.IsNullOrWhiteSpace(companyId)
            ? "TENANT"
            : "CONTROL";

        return new OutboxDispatchTenantContext(tenantId, companyId, plane);
    }
}
