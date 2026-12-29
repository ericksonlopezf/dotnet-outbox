// Copyright © Erickson Lopez. MIT License.
using System;
using System.Text.RegularExpressions;
using Microsoft.EntityFrameworkCore;

namespace EricksonLopez.Inbox.EntityFrameworkCore;

/// <summary>
/// Provides extension methods on <see cref="ModelBuilder"/> for mapping <see cref="InboxEntryEntity"/>.
/// </summary>
public static partial class InboxModelBuilderExtensions
{
    [GeneratedRegex("^[a-zA-Z0-9_]+$", RegexOptions.None, 1000)]
    private static partial Regex SafeIdentifierRegex();

    /// <summary>
    /// Configures the Entity Framework Core entity mapping, composite primary key, optimistic concurrency tokens,
    /// and expiration index for <see cref="InboxEntryEntity"/>.
    /// </summary>
    /// <param name="modelBuilder">The EF Core <see cref="ModelBuilder"/>.</param>
    /// <param name="tableName">The inbox table name. Default is <c>inbox_messages</c>.</param>
    /// <param name="schema">An optional database schema name. Default is <see langword="null"/>.</param>
    /// <returns>The <paramref name="modelBuilder"/> for fluent chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="modelBuilder"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="tableName"/> or <paramref name="schema"/> is not a safe SQL identifier.</exception>
    public static ModelBuilder MapInboxEntries(
        this ModelBuilder modelBuilder,
        string tableName = "inbox_messages",
        string? schema = null)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);
        ValidateIdentifier(tableName, nameof(tableName));

        if (!string.IsNullOrEmpty(schema))
        {
            ValidateIdentifier(schema, nameof(schema));
        }

        modelBuilder.Entity<InboxEntryEntity>(builder =>
        {
            if (string.IsNullOrEmpty(schema))
            {
                builder.ToTable(tableName);
            }
            else
            {
                builder.ToTable(tableName, schema);
            }

            builder.HasKey(e => new { e.MessageId, e.ConsumerName });

            builder.Property(e => e.MessageId)
                .HasColumnName("message_id")
                .HasMaxLength(256)
                .IsRequired();

            builder.Property(e => e.ConsumerName)
                .HasColumnName("consumer_name")
                .HasMaxLength(256)
                .IsRequired();

            builder.Property(e => e.Status)
                .HasColumnName("status")
                .HasConversion<short>()
                .IsConcurrencyToken()
                .IsRequired();

            builder.Property(e => e.LockedUntil)
                .HasColumnName("locked_until")
                .IsConcurrencyToken();

            builder.Property(e => e.ProcessedAt)
                .HasColumnName("processed_at")
                .IsRequired();

            builder.HasIndex(e => new { e.Status, e.ProcessedAt })
                .HasDatabaseName($"ix_{tableName}_status_processed_at");
        });

        return modelBuilder;
    }

    private static void ValidateIdentifier(string identifier, string paramName)
    {
        if (string.IsNullOrWhiteSpace(identifier) || !SafeIdentifierRegex().IsMatch(identifier))
        {
            throw new ArgumentException($"Invalid SQL identifier '{identifier}'.", paramName);
        }
    }
}
