// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Inbox.MySql;

/// <summary>
/// Represents configuration options for <see cref="MySqlInboxStore"/>.
/// </summary>
public sealed class MySqlInboxOptions
{
    /// <summary>
    /// Gets or sets the MySQL connection string used when opening standalone connections.
    /// </summary>
    /// <value>The connection string, or <see langword="null"/> when using a custom connection factory or ambient transactions. The default value is <see langword="null"/>.</value>
    public string? ConnectionString { get; set; }

    /// <summary>
    /// Gets or sets an optional MySQL database or schema prefix for the inbox table.
    /// </summary>
    /// <value>The schema name, or <see langword="null"/> to use the connection default database. The default value is <see langword="null"/>.</value>
    public string? SchemaName { get; set; }

    /// <summary>
    /// Gets or sets the inbox deduplication table name.
    /// </summary>
    /// <value>A valid SQL identifier for the table name. The default value is <c>inbox_messages</c>.</value>
    public string TableName { get; set; } = "inbox_messages";
}
