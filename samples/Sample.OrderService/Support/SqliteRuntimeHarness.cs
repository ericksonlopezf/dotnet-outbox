// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox.Sqlite;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Storage.Sqlite;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Options;

namespace Sample.OrderService.Support;

public sealed class SqliteRuntimeHarness : IAsyncDisposable
{
    private readonly string _connectionString;
    private readonly SqliteConnection _keeperConnection;

    private SqliteRuntimeHarness(string connectionString, SqliteConnection keeperConnection)
    {
        _connectionString = connectionString;
        _keeperConnection = keeperConnection;
    }

    public string ConnectionString => _connectionString;

    public static async Task<SqliteRuntimeHarness> CreateAsync(
        string outboxTableName = "messages",
        string inboxTableName = "inbox_messages",
        CancellationToken cancellationToken = default)
    {
        var dbName = $"showcase_{Guid.NewGuid():N}";
        var cs = $"Data Source={dbName};Mode=Memory;Cache=Shared";
        var keeper = new SqliteConnection(cs);
        await keeper.OpenAsync(cancellationToken);

        await using (var cmd = keeper.CreateCommand())
        {
            cmd.CommandText = $"""
                CREATE TABLE IF NOT EXISTS "{outboxTableName}" (
                    id TEXT PRIMARY KEY,
                    type TEXT NOT NULL,
                    payload BLOB NOT NULL,
                    correlation_id TEXT NULL,
                    causation_id TEXT NULL,
                    headers_json BLOB NOT NULL,
                    state INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    processed_at TEXT NULL,
                    deliver_at TEXT NULL,
                    retry_count INTEGER NOT NULL DEFAULT 0,
                    error TEXT NULL,
                    owner_id TEXT NULL,
                    fencing_token INTEGER NOT NULL DEFAULT 0
                );

                CREATE TABLE IF NOT EXISTS "{outboxTableName}_dead_letters" (
                    id TEXT PRIMARY KEY,
                    original_message_id TEXT NOT NULL,
                    type TEXT NOT NULL,
                    payload BLOB NOT NULL,
                    correlation_id TEXT NULL,
                    causation_id TEXT NULL,
                    headers_json BLOB NOT NULL,
                    created_at TEXT NOT NULL,
                    dead_lettered_at TEXT NOT NULL,
                    retry_count INTEGER NOT NULL,
                    reason TEXT NOT NULL,
                    last_error TEXT NULL
                );
                """;
            await cmd.ExecuteNonQueryAsync(cancellationToken);
        }

        var inboxStore = new SqliteInboxStore(
            () => new SqliteConnection(cs),
            Options.Create(new SqliteInboxOptions
            {
                ConnectionString = cs,
                TableName = inboxTableName
            }));
        await inboxStore.EnsureTableCreatedAsync(cancellationToken);

        return new SqliteRuntimeHarness(cs, keeper);
    }

    public async Task<SqliteConnection> OpenConnectionAsync(CancellationToken cancellationToken = default)
    {
        var conn = new SqliteConnection(_connectionString);
        await conn.OpenAsync(cancellationToken);
        return conn;
    }

    public SqliteConnection CreateConnection() => new(_connectionString);

    public SqliteOutboxRepository CreateOutboxRepository(OutboxRuntimeOptions? runtimeOptions = null) =>
        new(() => (IDbConnection)new SqliteConnection(_connectionString), Options.Create(runtimeOptions ?? new OutboxRuntimeOptions()));

    public SqliteDeadLetterRepository CreateDeadLetterRepository(OutboxRuntimeOptions? runtimeOptions = null) =>
        new(() => (IDbConnection)new SqliteConnection(_connectionString), new StaticOptionsMonitor<OutboxRuntimeOptions>(runtimeOptions ?? new OutboxRuntimeOptions()));

    public SqliteInboxStore CreateInboxStore(string tableName = "inbox_messages") =>
        new(() => new SqliteConnection(_connectionString), Options.Create(new SqliteInboxOptions
        {
            ConnectionString = _connectionString,
            TableName = tableName
        }));

    public ValueTask DisposeAsync() => _keeperConnection.DisposeAsync();
}

internal sealed class StaticOptionsMonitor<T>(T currentValue) : IOptionsMonitor<T>
{
    public T CurrentValue => currentValue;
    public T Get(string? name) => currentValue;
    public IDisposable? OnChange(Action<T, string?> listener) => null;
}
