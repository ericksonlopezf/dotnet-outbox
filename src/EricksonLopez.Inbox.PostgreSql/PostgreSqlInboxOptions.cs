// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Inbox.PostgreSql;

/// <summary>
/// Represents configuration options for <see cref="PostgreSqlInboxStore"/> and <see cref="PostgreSqlInboxDeadLetterStore"/>,
/// including table naming and multi-tenant / multi-company Row-Level Security (RLS) columns.
/// </summary>
public sealed class PostgreSqlInboxOptions
{
    /// <summary>
    /// Gets or sets the PostgreSQL schema containing the inbox and dead-letter tables.
    /// </summary>
    /// <value>A valid SQL identifier for the schema name. The default value is <c>public</c>.</value>
    public string SchemaName { get; set; } = "public";

    /// <summary>
    /// Gets or sets the inbox deduplication table name used by <see cref="PostgreSqlInboxStore"/>.
    /// </summary>
    /// <value>A valid SQL identifier for the table name. The default value is <c>inbox_messages</c>.</value>
    public string TableName { get; set; } = "inbox_messages";

    /// <summary>
    /// Gets or sets an optional separate active queue table name used by <see cref="PostgreSqlInboxDeadLetterStore"/> replay and metrics
    /// when both <see cref="PostgreSqlInboxStore"/> and <see cref="PostgreSqlInboxDeadLetterStore"/> share the same schema.
    /// </summary>
    /// <value>A valid SQL identifier, or <see langword="null"/> to fall back to <see cref="TableName"/>. The default value is <see langword="null"/>.</value>
    public string? QueueTableName { get; set; }

    /// <summary>
    /// Gets or sets the consumer Dead-Letter Queue (DLQ) table name.
    /// </summary>
    /// <value>A valid SQL identifier for the DLQ table name. The default value is <c>inbox_dlq</c>.</value>
    public string DeadLetterTableName { get; set; } = "inbox_dlq";

    /// <summary>
    /// Gets or sets a value indicating whether Row-Level Security (<c>ENABLE/FORCE ROW LEVEL SECURITY</c> and isolation policy) is emitted in generated DDL.
    /// </summary>
    /// <value><see langword="true"/> to emit RLS DDL; otherwise, <see langword="false"/>. The default value is <see langword="false"/>.</value>
    public bool EnableRowLevelSecurity { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether the inbox table includes a <c>tenant_id UUID</c> column populated from ambient or explicit tenant context.
    /// </summary>
    /// <value><see langword="true"/> to include the tenant column; otherwise, <see langword="false"/>. The default value is <see langword="false"/>.</value>
    public bool EnableTenantColumn { get; set; }

    /// <summary>
    /// Gets or sets the tenant column name used when <see cref="EnableTenantColumn"/> is <see langword="true"/>.
    /// </summary>
    /// <value>A valid SQL identifier for the tenant column. The default value is <c>tenant_id</c>.</value>
    public string TenantColumnName { get; set; } = "tenant_id";

    /// <summary>
    /// Gets or sets a value indicating whether the inbox table includes a <c>company_id UUID</c> column populated from ambient or explicit company context.
    /// </summary>
    /// <value><see langword="true"/> to include the company column; otherwise, <see langword="false"/>. The default value is <see langword="false"/>.</value>
    public bool EnableCompanyColumn { get; set; }

    /// <summary>
    /// Gets or sets the company column name used when <see cref="EnableCompanyColumn"/> is <see langword="true"/>.
    /// </summary>
    /// <value>A valid SQL identifier for the company column. The default value is <c>company_id</c>.</value>
    public string CompanyColumnName { get; set; } = "company_id";

    /// <summary>
    /// Gets or sets an optional ambient tenant UUID resolver invoked when claiming entries without an explicit tenant argument.
    /// </summary>
    /// <value>A delegate returning the ambient tenant <see cref="Guid"/>, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public Func<Guid?>? AmbientTenantIdResolver { get; set; }

    /// <summary>
    /// Gets or sets an optional ambient company UUID resolver invoked when claiming entries without an explicit company argument.
    /// </summary>
    /// <value>A delegate returning the ambient company <see cref="Guid"/>, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public Func<Guid?>? AmbientCompanyIdResolver { get; set; }
}
