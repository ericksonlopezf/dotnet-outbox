// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace EricksonLopez.Outbox.Storage.PostgreSql;

/// <summary>
/// Defines a contract for configuring PostgreSQL session context parameters (such as tenant/company context)
/// for Row Level Security (RLS) and multi-tenant isolation.
/// </summary>
public interface IPostgreSqlSessionContext
{
    /// <summary>
    /// Sets the session context parameter on the specified PostgreSQL connection.
    /// </summary>
    /// <param name="connection">The PostgreSQL connection.</param>
    /// <param name="tenantId">The tenant or company identifier value.</param>
    /// <param name="isLocal"><see langword="true"/> to scope the setting to the current transaction; <see langword="false"/> for session-wide scope; or <see langword="null"/> to use the configured default.</param>
    /// <param name="transaction">The optional PostgreSQL transaction.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) operation.</returns>
    ValueTask SetSessionContextAsync(
        NpgsqlConnection connection,
        string tenantId,
        bool? isLocal = null,
        NpgsqlTransaction? transaction = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Opens a connection from the configured data source and sets the session context parameter.
    /// </summary>
    /// <param name="tenantId">The tenant or company identifier value.</param>
    /// <param name="isLocal"><see langword="true"/> to scope the setting to the current transaction; <see langword="false"/> for session-wide scope; or <see langword="null"/> to use the configured default.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) operation.</returns>
    ValueTask SetSessionContextAsync(
        string tenantId,
        bool? isLocal = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Resets the session context parameter on the specified PostgreSQL connection to an empty value.
    /// </summary>
    /// <param name="connection">The PostgreSQL connection.</param>
    /// <param name="isLocal"><see langword="true"/> to scope the reset to the current transaction; <see langword="false"/> for session-wide scope; or <see langword="null"/> to use the configured default.</param>
    /// <param name="transaction">The optional PostgreSQL transaction.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) operation.</returns>
    [CLSCompliant(false)]
    ValueTask ResetSessionContextAsync(
        NpgsqlConnection connection,
        bool? isLocal = null,
        NpgsqlTransaction? transaction = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Applies or resets the primary and any additional configured tenant session context parameters
    /// on the specified PostgreSQL connection and optional transaction. When <paramref name="tenantId"/>
    /// is <see langword="null"/> or whitespace, the session context parameters are reset to empty strings.
    /// </summary>
    /// <param name="connection">The PostgreSQL connection.</param>
    /// <param name="tenantId">The tenant or company identifier value, or <see langword="null"/> to clear.</param>
    /// <param name="isLocal"><see langword="true"/> to scope the setting to the current transaction; <see langword="false"/> for session-wide scope; or <see langword="null"/> to use the configured default.</param>
    /// <param name="transaction">The optional PostgreSQL transaction.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) operation.</returns>
    [CLSCompliant(false)]
    ValueTask ApplyTenantSessionContextAsync(
        NpgsqlConnection connection,
        string? tenantId,
        bool? isLocal = null,
        NpgsqlTransaction? transaction = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Applies or resets the primary and any additional configured tenant session context parameters
    /// on the specified database connection and optional transaction.
    /// </summary>
    /// <param name="connection">The database connection.</param>
    /// <param name="tenantId">The tenant or company identifier value, or <see langword="null"/> to clear.</param>
    /// <param name="isLocal"><see langword="true"/> to scope the setting to the current transaction; <see langword="false"/> for session-wide scope; or <see langword="null"/> to use the configured default.</param>
    /// <param name="transaction">The optional database transaction.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) operation.</returns>
    ValueTask ApplyTenantSessionContextAsync(
        IDbConnection connection,
        string? tenantId,
        bool? isLocal = null,
        IDbTransaction? transaction = null,
        CancellationToken cancellationToken = default);
}
