// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace EricksonLopez.Outbox.Storage.PostgreSql;

/// <summary>
/// Represents configuration options specific to the PostgreSQL outbox storage engine, including multi-tenant Row-Level Security (RLS),
/// configurable lease owner columns (<c>locked_by</c> or <c>owner_id</c>), <c>SECURITY DEFINER</c> worker functions, and per-message context rehydration.
/// </summary>
public sealed class PostgreSqlStorageOptions
{
    /// <summary>
    /// Gets or sets the name of the PostgreSQL session setting used for tenant or company isolation under Row-Level Security (RLS).
    /// </summary>
    /// <value>A valid PostgreSQL custom GUC setting name. The default value is <c>"app.current_company_id"</c>.</value>
    public string SessionContextSettingName { get; set; } = "app.current_company_id";

    /// <summary>
    /// Gets or sets a value indicating whether the session context setting is local to the current transaction.
    /// </summary>
    /// <value><see langword="true"/> to execute <c>set_config(name, value, true)</c> scoped to the current transaction; otherwise, <see langword="false"/>. The default value is <see langword="true"/>.</value>
    public bool SessionContextIsLocal { get; set; } = true;

    /// <summary>
    /// Gets or sets a value indicating whether to automatically propagate the message tenant and company context
    /// during background dispatch.
    /// </summary>
    /// <value><see langword="true"/> to enable automatic context propagation; otherwise, <see langword="false"/>. The default value is <see langword="true"/>.</value>
    public bool EnableSessionContextPropagation { get; set; } = true;

    /// <summary>
    /// Gets or sets the maximum number of delivery retry attempts before a message is moved to the dead-letter queue.
    /// </summary>
    /// <value>A positive integer count of retry attempts. The default value is <c>5</c>.</value>
    public int MaxDeliveryRetries { get; set; } = 5;

    /// <summary>
    /// Gets or sets a value indicating whether messages exceeding maximum retries are atomically moved to the dead-letter table.
    /// </summary>
    /// <value><see langword="true"/> to move dead-lettered messages atomically; otherwise, <see langword="false"/>. The default value is <see langword="true"/>.</value>
    public bool EnableAtomicDeadLetterTransfer { get; set; } = true;

    /// <summary>
    /// Gets or sets a value indicating whether to use <c>FOR UPDATE SKIP LOCKED</c> during polling to prevent lock contention across multiple consumers.
    /// </summary>
    /// <value><see langword="true"/> to append <c>FOR UPDATE SKIP LOCKED</c>; <see langword="false"/> for blocking <c>FOR UPDATE</c>. The default value is <see langword="true"/>.</value>
    public bool UseSkipLocked { get; set; } = true;

    /// <summary>
    /// Gets or sets a value indicating whether the <c>payload</c> column is stored as PostgreSQL <c>BYTEA</c> instead of <c>JSONB</c>.
    /// </summary>
    /// <value><see langword="true"/> for binary <c>BYTEA</c> storage (such as Protobuf or MessagePack); <see langword="false"/> for <c>JSONB</c>. The default value is <see langword="false"/>.</value>
    public bool UseBinaryPayload { get; set; }

    /// <summary>
    /// Gets or sets additional PostgreSQL session setting names populated alongside <see cref="SessionContextSettingName"/>
    /// during multi-tenant RLS context propagation.
    /// </summary>
    /// <value>A list of valid PostgreSQL custom GUC setting names. The default value contains <c>"app.current_tenant_id"</c> and <c>"app.current_tenant"</c>.</value>
    public IReadOnlyList<string> AdditionalSessionContextSettingNames { get; set; } =
        ["app.current_tenant_id", "app.current_tenant"];

    /// <summary>
    /// Gets or sets the PostgreSQL session setting name used for the multi-plane execution discriminator (<c>TENANT</c> or <c>CONTROL</c>).
    /// </summary>
    /// <value>A valid PostgreSQL custom GUC setting name. The default value is <c>"app.current_plane"</c>.</value>
    public string PlaneSessionSettingName { get; set; } = "app.current_plane";

    /// <summary>
    /// Gets or sets a value indicating whether the outbox table includes a dedicated tenant or company column for PostgreSQL Row-Level Security (RLS).
    /// </summary>
    /// <value><see langword="true"/> to include the tenant column on inserts and reads; otherwise, <see langword="false"/>. The default value is <see langword="false"/>.</value>
    public bool EnableTenantColumn { get; set; }

    /// <summary>
    /// Gets or sets the column name in the outbox table used to store the tenant or company identifier when <see cref="EnableTenantColumn"/> is enabled.
    /// </summary>
    /// <value>A valid SQL identifier. The default value is <c>"company_id"</c>.</value>
    public string TenantColumnName { get; set; } = "company_id";

    /// <summary>
    /// Gets or sets a value indicating whether <see cref="TenantColumnName"/> is typed as PostgreSQL <c>UUID</c> rather than <c>VARCHAR</c> or <c>TEXT</c>.
    /// </summary>
    /// <value><see langword="true"/> for PostgreSQL <c>UUID</c>; <see langword="false"/> for text. The default value is <see langword="false"/>.</value>
    public bool TenantColumnIsUuid { get; set; }

    /// <summary>
    /// Gets or sets an optional zero-argument SQL function call expression (such as <c>core.current_company_id()</c>) used via <c>COALESCE(@TenantId, expr)</c>
    /// during transactional <c>INSERT</c> or <c>UNNEST</c> when <see cref="EnableTenantColumn"/> and <see cref="TenantColumnIsUuid"/> are enabled.
    /// </summary>
    /// <value>A validated zero-argument SQL function call expression, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public string? TenantInsertFallbackSqlFunction { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether the outbox table includes an explicit secondary holding company column alongside <c>tenant_id</c>.
    /// </summary>
    /// <value><see langword="true"/> to include the secondary company column in dual-scope RLS inserts; otherwise, <see langword="false"/>. The default value is <see langword="false"/>.</value>
    public bool EnableCompanyColumn { get; set; }

    /// <summary>
    /// Gets or sets the holding company column name when <see cref="EnableCompanyColumn"/> is enabled.
    /// </summary>
    /// <value>A valid SQL identifier. The default value is <c>"company_id"</c>.</value>
    public string CompanyColumnName { get; set; } = "company_id";

    /// <summary>
    /// Gets or sets a value indicating whether <see cref="CompanyColumnName"/> is typed as PostgreSQL <c>UUID</c>.
    /// </summary>
    /// <value><see langword="true"/> for PostgreSQL <c>UUID</c>; <see langword="false"/> for text. The default value is <see langword="true"/>.</value>
    public bool CompanyColumnIsUuid { get; set; } = true;

    /// <summary>
    /// Gets or sets an optional zero-argument SQL fallback function expression (such as <c>core.current_company_id()</c>) for <see cref="CompanyColumnName"/> on insert.
    /// </summary>
    /// <value>A validated zero-argument SQL function call expression, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public string? CompanyInsertFallbackSqlFunction { get; set; }

    /// <summary>
    /// Gets or sets the maximum number of messages written per PostgreSQL batch statement before automatic chunking.
    /// </summary>
    /// <value>A positive integer row count (capped internally at <c>2000</c> in <see cref="RlsAwarePostgreSqlOutboxStorage"/> to stay below PostgreSQL parameter limits). The default value is <c>1000</c>.</value>
    public int MaxInsertBatchChunkSize { get; set; } = 1000;

    /// <summary>
    /// Gets or sets the column name used to record the worker instance holding the active dispatch lease.
    /// </summary>
    /// <value>A valid SQL identifier (such as <c>"owner_id"</c> or <c>"locked_by"</c>). The default value is <c>"owner_id"</c>.</value>
    public string LockOwnerColumnName { get; set; } = "owner_id";

    /// <summary>
    /// Gets or sets a value indicating whether <see cref="LockOwnerColumnName"/> is typed as <c>VARCHAR</c> or <c>TEXT</c> rather than <c>UUID</c>.
    /// </summary>
    /// <value><see langword="true"/> when stored as text; <see langword="false"/> when stored as <c>UUID</c>. The default value is <see langword="false"/>.</value>
    public bool LockOwnerColumnIsText { get; set; }

    /// <summary>
    /// Gets or sets an optional lease-expiration timestamp column name (such as <c>locked_until</c>) updated when claiming pending messages
    /// and cleared upon completion, failure, or stale lease reclamation.
    /// </summary>
    /// <value>A valid SQL identifier, or <see langword="null"/> when explicit expiration timestamps are not tracked. The default value is <see langword="null"/>.</value>
    public string? LeaseExpirationColumnName { get; set; }

    /// <summary>
    /// Gets or sets the lease duration applied when claiming pending messages via <see cref="LeaseExpirationColumnName"/> or <see cref="ClaimPendingFunctionName"/>.
    /// </summary>
    /// <value>A duration enforced as at least 1 second in repository queries. The default value is <c>60</c> seconds (<see cref="TimeSpan.FromSeconds(double)"/>).</value>
    public TimeSpan LeaseDuration { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>
    /// Gets or sets an optional schema-qualified <c>SECURITY DEFINER</c> PostgreSQL function name (for example, <c>outbox.claim_pending_messages</c>)
    /// invoked with <c>(@OwnerId, @BatchSize, @LeaseSeconds)</c> so background workers running as <c>NOBYPASSRLS</c> roles
    /// can atomically claim pending messages across tenants under <c>FORCE ROW LEVEL SECURITY</c>.
    /// </summary>
    /// <value>A validated SQL function name, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public string? ClaimPendingFunctionName { get; set; }

    /// <summary>
    /// Gets or sets an optional schema-qualified <c>SECURITY DEFINER</c> PostgreSQL function name (for example, <c>outbox.complete_outbox_message</c>)
    /// invoked per completed message inside a single pipelined <see cref="NpgsqlBatch"/> with <c>($1, $2, $3, $4)</c>.
    /// </summary>
    /// <value>A validated SQL function name, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public string? CompleteMessageFunctionName { get; set; }

    /// <summary>
    /// Gets or sets an optional schema-qualified <c>SECURITY DEFINER</c> PostgreSQL batch function name (for example, <c>outbox.complete_messages</c>)
    /// invoked once per batch with <c>(@OwnerId, @Ids, @CreatedAts, @DeleteOnDispatch)</c>.
    /// </summary>
    /// <value>A validated SQL function name, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public string? CompleteMessagesBatchFunctionName { get; set; }

    /// <summary>
    /// Gets or sets an optional schema-qualified <c>SECURITY DEFINER</c> PostgreSQL function name (for example, <c>outbox.fail_outbox_message</c>)
    /// invoked per failed message inside a single pipelined <see cref="NpgsqlBatch"/> with <c>($1, $2, $3, $4, $5, $6)</c>.
    /// </summary>
    /// <value>A validated SQL function name, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public string? FailMessageFunctionName { get; set; }

    /// <summary>
    /// Gets or sets an optional schema-qualified <c>SECURITY DEFINER</c> PostgreSQL batch function name (for example, <c>outbox.fail_messages</c>)
    /// invoked once per batch with <c>(@OwnerId, @Ids, @CreatedAts, @State, @Error, @MaxBackoffSeconds)</c>.
    /// </summary>
    /// <value>A validated SQL function name, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public string? FailMessagesBatchFunctionName { get; set; }

    /// <summary>
    /// Gets or sets an optional schema-qualified <c>SECURITY DEFINER</c> PostgreSQL function name (for example, <c>outbox.reclaim_stale_messages</c>)
    /// invoked with <c>(@StaleSeconds, @MaxAgeDays, @ReclaimLimit, @MaxRetryCount)</c> to recover expired leases under <c>FORCE ROW LEVEL SECURITY</c>.
    /// </summary>
    /// <value>A validated SQL function name, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public string? ReclaimStaleFunctionName { get; set; }

    /// <summary>
    /// Gets or sets an optional schema-qualified <c>SECURITY DEFINER</c> PostgreSQL function name (for example, <c>outbox.get_pending_count</c>)
    /// invoked with no arguments to count pending messages under <c>FORCE ROW LEVEL SECURITY</c>.
    /// </summary>
    /// <value>A validated SQL function name, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public string? GetPendingCountFunctionName { get; set; }

    /// <summary>
    /// Gets or sets an optional transaction-scoped session initialization callback executed inside an explicit <see cref="NpgsqlTransaction"/>
    /// before background worker repository operations when direct table SQL is used under Row-Level Security.
    /// </summary>
    /// <value>An asynchronous callback receiving connection, transaction, and cancellation token, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    [CLSCompliant(false)]
    public Func<NpgsqlConnection, NpgsqlTransaction, CancellationToken, ValueTask>? WorkerSessionContextCallback { get; set; }

    /// <summary>
    /// Gets or sets an optional custom override delegate for claiming pending messages when bespoke stored-function parameter signatures are required.
    /// </summary>
    /// <value>A custom claim delegate, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    [CLSCompliant(false)]
    public Func<NpgsqlConnection, string, int, TimeSpan, CancellationToken, ValueTask<IReadOnlyList<OutboxMessage>>>? CustomClaimPendingCallback { get; set; }

    /// <summary>
    /// Gets or sets an optional custom override delegate for marking claimed messages as dispatched.
    /// </summary>
    /// <value>A custom completion delegate, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    [CLSCompliant(false)]
    public Func<NpgsqlConnection, string, IReadOnlyList<OutboxMessage>, CancellationToken, ValueTask>? CustomMarkDispatchedCallback { get; set; }

    /// <summary>
    /// Gets or sets an optional custom override delegate for marking claimed messages as failed or dead-lettered.
    /// </summary>
    /// <value>A custom failure-recording delegate, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    [CLSCompliant(false)]
    public Func<NpgsqlConnection, string, IReadOnlyList<OutboxMessage>, string, bool, CancellationToken, ValueTask>? CustomMarkFailedCallback { get; set; }

    /// <summary>
    /// Gets or sets an optional per-message ambient scope factory invoked by <see cref="PostgreSqlSessionContextMiddleware"/>
    /// to rehydrate application execution context (<c>TenantId</c>, <c>CompanyId</c>, <c>ExecutionPlane</c>) before dispatching each message.
    /// </summary>
    /// <value>A per-message scope factory delegate, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public Func<OutboxMessage, OutboxMessageMetadata, OutboxDispatchTenantContext, CancellationToken, ValueTask<IDisposable?>>? PerMessageDispatchScopeCallback { get; set; }

    /// <summary>
    /// Configures the storage options for a <c>FORCE ROW LEVEL SECURITY</c> multi-tenant PostgreSQL schema using
    /// <c>locked_by VARCHAR</c>, <c>locked_until TIMESTAMPTZ</c>, and <c>company_id UUID</c>.
    /// </summary>
    /// <param name="claimPendingFunction">Optional <c>SECURITY DEFINER</c> claim function (e.g., <c>outbox.claim_pending_messages</c>).</param>
    /// <param name="completeMessageFunction">Optional <c>SECURITY DEFINER</c> per-message completion function (e.g., <c>outbox.complete_outbox_message</c>).</param>
    /// <param name="failMessageFunction">Optional <c>SECURITY DEFINER</c> per-message failure function (e.g., <c>outbox.fail_outbox_message</c>).</param>
    /// <param name="tenantInsertFallbackSqlFunction">Optional SQL function fallback for <c>company_id</c> on insert (e.g., <c>core.current_company_id()</c>).</param>
    /// <returns>This <see cref="PostgreSqlStorageOptions"/> instance for chaining.</returns>
    public PostgreSqlStorageOptions ConfigureRlsLockedBySchema(
        string? claimPendingFunction = null,
        string? completeMessageFunction = null,
        string? failMessageFunction = null,
        string? tenantInsertFallbackSqlFunction = "core.current_company_id()")
    {
        EnableTenantColumn = true;
        TenantColumnName = "company_id";
        TenantColumnIsUuid = true;
        TenantInsertFallbackSqlFunction = tenantInsertFallbackSqlFunction;
        LockOwnerColumnName = "locked_by";
        LockOwnerColumnIsText = true;
        LeaseExpirationColumnName = "locked_until";
        ClaimPendingFunctionName = claimPendingFunction;
        CompleteMessageFunctionName = completeMessageFunction;
        FailMessageFunctionName = failMessageFunction;
        return this;
    }
}
