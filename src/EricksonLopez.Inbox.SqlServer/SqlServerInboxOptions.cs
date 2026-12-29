// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Inbox.SqlServer;

/// <summary>
/// Represents configuration options for <see cref="SqlServerInboxStore"/>.
/// </summary>
public sealed class SqlServerInboxOptions
{
    /// <summary>
    /// Gets or sets the SQL Server connection string used when opening standalone connections.
    /// </summary>
    /// <value>The connection string, or <see langword="null"/> when using a custom connection factory or ambient transactions. The default value is <see langword="null"/>.</value>
    public string? ConnectionString { get; set; }

    /// <summary>
    /// Gets or sets the SQL Server schema containing the inbox table.
    /// </summary>
    /// <value>A valid SQL identifier for the schema name. The default value is <c>dbo</c>.</value>
    public string SchemaName { get; set; } = "dbo";

    /// <summary>
    /// Gets or sets the inbox deduplication table name.
    /// </summary>
    /// <value>A valid SQL identifier for the table name. The default value is <c>inbox_messages</c>.</value>
    public string TableName { get; set; } = "inbox_messages";
}
