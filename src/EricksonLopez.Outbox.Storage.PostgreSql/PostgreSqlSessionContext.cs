// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Options;
using Npgsql;

namespace EricksonLopez.Outbox.Storage.PostgreSql;

/// <summary>
/// Provides PostgreSQL session context configuration (such as tenant/company context propagation)
/// for Row Level Security (RLS) and multi-tenant database isolation.
/// </summary>
public sealed partial class PostgreSqlSessionContext : IPostgreSqlSessionContext
{
    private readonly NpgsqlDataSource? _dataSource;
    private readonly PostgreSqlStorageOptions _options;

    /// <summary>
    /// Initializes a new instance of the <see cref="PostgreSqlSessionContext"/> class for connection-scoped usage.
    /// </summary>
    /// <param name="options">The PostgreSQL storage options.</param>
    /// <exception cref="ArgumentException">A configured session setting name in <paramref name="options"/> contains invalid characters.</exception>
    public PostgreSqlSessionContext(IOptions<PostgreSqlStorageOptions>? options = null)
    {
        _options = options?.Value ?? new PostgreSqlStorageOptions();
        ValidateOptions(_options);
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="PostgreSqlSessionContext"/> class.
    /// </summary>
    /// <param name="dataSource">The PostgreSQL data source.</param>
    /// <param name="options">The PostgreSQL storage options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="dataSource"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">A configured session setting name in <paramref name="options"/> contains invalid characters.</exception>
    [CLSCompliant(false)]
    public PostgreSqlSessionContext(
        NpgsqlDataSource dataSource,
        IOptions<PostgreSqlStorageOptions>? options = null)
    {
        _dataSource = dataSource ?? throw new ArgumentNullException(nameof(dataSource));
        _options = options?.Value ?? new PostgreSqlStorageOptions();
        ValidateOptions(_options);
    }

    /// <inheritdoc/>
    [CLSCompliant(false)]
    public async ValueTask SetSessionContextAsync(
        NpgsqlConnection connection,
        string tenantId,
        bool? isLocal = null,
        NpgsqlTransaction? transaction = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);

        await ApplyTenantSessionContextAsync(connection, tenantId, isLocal, transaction, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <inheritdoc/>
    /// <remarks>
    /// When <c>isLocal</c> resolves to <see langword="true"/>, PostgreSQL <c>set_config(..., true)</c> is scoped strictly
    /// to an active transaction and expires immediately upon <c>COMMIT</c>. Pass an open <see cref="NpgsqlConnection"/>
    /// and active <see cref="NpgsqlTransaction"/> to <see cref="SetSessionContextAsync(NpgsqlConnection, string, bool?, NpgsqlTransaction?, CancellationToken)"/>
    /// or <see cref="ApplyDispatchContextAsync"/> for transaction-local RLS isolation.
    /// </remarks>
    public async ValueTask SetSessionContextAsync(
        string tenantId,
        bool? isLocal = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);

        if (_dataSource is null)
        {
            throw new InvalidOperationException(
                "An NpgsqlDataSource must be provided to open a standalone connection for session context configuration.");
        }

        bool effectiveIsLocal = isLocal ?? _options.SessionContextIsLocal;
        if (effectiveIsLocal)
        {
            throw new InvalidOperationException(
                "Transaction-local PostgreSQL session context (isLocal = true) requires an open NpgsqlConnection and active NpgsqlTransaction.");
        }

        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await SetSessionContextAsync(connection, tenantId, isLocal: false, transaction: null, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Applies the rehydrated multi-plane <see cref="OutboxDispatchTenantContext"/> (<c>app.current_plane</c>, <c>app.current_tenant_id</c>, <c>app.current_company_id</c>)
    /// onto an active <see cref="NpgsqlTransaction"/> in a single roundtrip using transaction-scoped <c>set_config(..., true)</c>.
    /// </summary>
    /// <param name="connection">The open PostgreSQL connection.</param>
    /// <param name="transaction">The active PostgreSQL transaction.</param>
    /// <param name="context">The rehydrated tenant/company/plane dispatch context.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) operation.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="connection"/> or <paramref name="transaction"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">A configured session setting name in storage options contains invalid characters.</exception>
    [CLSCompliant(false)]
    public ValueTask ApplyDispatchContextAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        OutboxDispatchTenantContext context,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        return ApplyDispatchContextCoreAsync(connection, transaction, _options, context, cancellationToken);
    }

    internal static async ValueTask ApplyDispatchContextCoreAsync(
        IDbConnection connection,
        IDbTransaction transaction,
        PostgreSqlStorageOptions options,
        OutboxDispatchTenantContext context,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        ValidateOptions(options);

        if (string.IsNullOrWhiteSpace(options.PlaneSessionSettingName) || !SettingNameRegex().IsMatch(options.PlaneSessionSettingName))
        {
            throw new ArgumentException("Plane session context setting name contains invalid characters.", nameof(context));
        }

        const string sql = "SELECT set_config(@PlaneSetting, @PlaneVal, true), set_config('app.current_tenant_id', @TenantVal, true), set_config(@CompanySetting, @CompanyVal, true);";
        var planeVal = context.ExecutionPlane ?? string.Empty;
        var tenantVal = context.TenantId ?? context.CompanyId ?? string.Empty;
        var companyVal = context.CompanyId ?? context.TenantId ?? string.Empty;

        using var cmd = connection.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = sql;

        if (cmd is DbCommand dbCommand)
        {
            dbCommand.Parameters.Add(new NpgsqlParameter("PlaneSetting", NpgsqlTypes.NpgsqlDbType.Text) { Value = options.PlaneSessionSettingName });
            dbCommand.Parameters.Add(new NpgsqlParameter("PlaneVal", NpgsqlTypes.NpgsqlDbType.Text) { Value = planeVal });
            dbCommand.Parameters.Add(new NpgsqlParameter("TenantVal", NpgsqlTypes.NpgsqlDbType.Text) { Value = tenantVal });
            dbCommand.Parameters.Add(new NpgsqlParameter("CompanySetting", NpgsqlTypes.NpgsqlDbType.Text) { Value = options.SessionContextSettingName });
            dbCommand.Parameters.Add(new NpgsqlParameter("CompanyVal", NpgsqlTypes.NpgsqlDbType.Text) { Value = companyVal });
            await dbCommand.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
        else
        {
            AddParameter(cmd, "PlaneSetting", DbType.String, options.PlaneSessionSettingName);
            AddParameter(cmd, "PlaneVal", DbType.String, planeVal);
            AddParameter(cmd, "TenantVal", DbType.String, tenantVal);
            AddParameter(cmd, "CompanySetting", DbType.String, options.SessionContextSettingName);
            AddParameter(cmd, "CompanyVal", DbType.String, companyVal);
            cancellationToken.ThrowIfCancellationRequested();
            cmd.ExecuteNonQuery();
        }
    }

    /// <inheritdoc/>
    [CLSCompliant(false)]
    public ValueTask ResetSessionContextAsync(
        NpgsqlConnection connection,
        bool? isLocal = null,
        NpgsqlTransaction? transaction = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        return ResetSessionContextCoreAsync(connection, isLocal ?? _options.SessionContextIsLocal, transaction, _options, cancellationToken);
    }

    internal static async ValueTask ResetSessionContextCoreAsync(
        IDbConnection connection,
        bool effectiveIsLocal,
        IDbTransaction? transaction,
        PostgreSqlStorageOptions options,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);

        await ApplyTenantSessionContextCoreAsync(
            connection,
            tenantId: null,
            effectiveIsLocal,
            transaction,
            options,
            cancellationToken).ConfigureAwait(false);

        if (!string.IsNullOrWhiteSpace(options.PlaneSessionSettingName) &&
            !string.Equals(options.PlaneSessionSettingName, options.SessionContextSettingName, StringComparison.Ordinal) &&
            !ContainsSetting(options.AdditionalSessionContextSettingNames, options.PlaneSessionSettingName))
        {
            if (!SettingNameRegex().IsMatch(options.PlaneSessionSettingName))
            {
                throw new ArgumentException("Plane session context setting name contains invalid characters.", nameof(connection));
            }

            await ExecuteSetConfigAsync(
                connection,
                options.PlaneSessionSettingName,
                string.Empty,
                effectiveIsLocal,
                transaction,
                cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc/>
    [CLSCompliant(false)]
    public ValueTask ApplyTenantSessionContextAsync(
        NpgsqlConnection connection,
        string? tenantId,
        bool? isLocal = null,
        NpgsqlTransaction? transaction = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);

        return ApplyTenantSessionContextCoreAsync(
            connection,
            tenantId,
            isLocal ?? _options.SessionContextIsLocal,
            transaction,
            _options,
            cancellationToken);
    }

    /// <inheritdoc/>
    public ValueTask ApplyTenantSessionContextAsync(
        IDbConnection connection,
        string? tenantId,
        bool? isLocal = null,
        IDbTransaction? transaction = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);

        return ApplyTenantSessionContextCoreAsync(
            connection,
            tenantId,
            isLocal ?? _options.SessionContextIsLocal,
            transaction,
            _options,
            cancellationToken);
    }

    internal static async ValueTask ApplyTenantSessionContextCoreAsync(
        IDbConnection connection,
        string? tenantId,
        bool isLocal,
        IDbTransaction? transaction,
        PostgreSqlStorageOptions options,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(options);
        ValidateOptions(options);

        if (isLocal && transaction is null)
        {
            throw new InvalidOperationException(
                "An active database transaction is required when applying transaction-local (isLocal = true) PostgreSQL session context.");
        }

        string normalizedValue = string.IsNullOrWhiteSpace(tenantId) ? string.Empty : tenantId;

        await ExecuteSetConfigAsync(
            connection,
            options.SessionContextSettingName,
            normalizedValue,
            isLocal,
            transaction,
            cancellationToken).ConfigureAwait(false);

        var additionalNames = options.AdditionalSessionContextSettingNames;
        if (additionalNames is { Count: > 0 })
        {
            for (int i = 0; i < additionalNames.Count; i++)
            {
                var settingName = additionalNames[i];
                if (!string.IsNullOrWhiteSpace(settingName) &&
                    !string.Equals(settingName, options.SessionContextSettingName, StringComparison.Ordinal))
                {
                    await ExecuteSetConfigAsync(
                        connection,
                        settingName,
                        normalizedValue,
                        isLocal,
                        transaction,
                        cancellationToken).ConfigureAwait(false);
                }
            }
        }
    }

    private static bool ContainsSetting(System.Collections.Generic.IReadOnlyList<string>? settings, string candidate)
    {
        if (settings is null)
        {
            return false;
        }

        for (int i = 0; i < settings.Count; i++)
        {
            if (string.Equals(settings[i], candidate, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    private static async ValueTask ExecuteSetConfigAsync(
        IDbConnection connection,
        string settingName,
        string value,
        bool isLocal,
        IDbTransaction? transaction,
        CancellationToken cancellationToken)
    {
        const string sql = "SELECT set_config(@SettingName, @TenantId, @IsLocal);";

        using var cmd = connection.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = sql;

        if (cmd is DbCommand dbCommand)
        {
            dbCommand.Parameters.Add(new NpgsqlParameter("SettingName", NpgsqlTypes.NpgsqlDbType.Text) { Value = settingName });
            dbCommand.Parameters.Add(new NpgsqlParameter("TenantId", NpgsqlTypes.NpgsqlDbType.Text) { Value = value });
            dbCommand.Parameters.Add(new NpgsqlParameter("IsLocal", NpgsqlTypes.NpgsqlDbType.Boolean) { Value = isLocal });
            await dbCommand.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
        else
        {
            AddParameter(cmd, "SettingName", DbType.String, settingName);
            AddParameter(cmd, "TenantId", DbType.String, value);
            AddParameter(cmd, "IsLocal", DbType.Boolean, isLocal);
            cancellationToken.ThrowIfCancellationRequested();
            cmd.ExecuteNonQuery();
        }
    }

    private static void AddParameter(IDbCommand command, string name, DbType dbType, object value)
    {
        var parameter = command.CreateParameter();
        parameter.ParameterName = name;
        parameter.DbType = dbType;
        parameter.Value = value;
        command.Parameters.Add(parameter);
    }

    internal static void ValidateOptions(PostgreSqlStorageOptions options)
    {
        if (string.IsNullOrWhiteSpace(options.SessionContextSettingName) ||
            !SettingNameRegex().IsMatch(options.SessionContextSettingName))
        {
            throw new ArgumentException("Session context setting name contains invalid characters.", nameof(options));
        }

        if (!string.IsNullOrWhiteSpace(options.PlaneSessionSettingName) &&
            !SettingNameRegex().IsMatch(options.PlaneSessionSettingName))
        {
            throw new ArgumentException("Plane session context setting name contains invalid characters.", nameof(options));
        }

        if (options.AdditionalSessionContextSettingNames is { Count: > 0 })
        {
            for (int i = 0; i < options.AdditionalSessionContextSettingNames.Count; i++)
            {
                var additional = options.AdditionalSessionContextSettingNames[i];
                if (string.IsNullOrWhiteSpace(additional) || !SettingNameRegex().IsMatch(additional))
                {
                    throw new ArgumentException(
                        $"Additional session context setting name '{additional}' contains invalid characters.",
                        nameof(options));
                }
            }
        }
    }

    [GeneratedRegex("^[a-zA-Z0-9_.]+$", RegexOptions.None, 1000)]
    private static partial Regex SettingNameRegex();
}
