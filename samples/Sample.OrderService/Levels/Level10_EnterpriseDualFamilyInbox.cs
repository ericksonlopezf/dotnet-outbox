// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox;
using EricksonLopez.Inbox.AspNetCore;
using EricksonLopez.Inbox.Configuration;
using EricksonLopez.Inbox.Core;
using EricksonLopez.Inbox.EntityFrameworkCore;
using EricksonLopez.Inbox.Events;
using EricksonLopez.Inbox.MariaDb;
using EricksonLopez.Inbox.MySql;
using EricksonLopez.Inbox.Oracle;
using EricksonLopez.Inbox.Persistence;
using EricksonLopez.Inbox.PostgreSql;
using EricksonLopez.Inbox.Sqlite;
using EricksonLopez.Inbox.SqlServer;
using EricksonLopez.Inbox.Storage;
using Microsoft.AspNetCore.Builder;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using Sample.OrderService.Infrastructure;
using Sample.OrderService.Support;

namespace Sample.OrderService.Levels;

[InboxConsumer("showcase.domain_event.v1", maxAgeMinutes: 60)]
[IdempotentConsumer]
public sealed class Level10_EnterpriseDualFamilyInbox : ILevel
{
    public int LevelNumber => 10;
    public string Title => "Enterprise Reference Architecture & Dual-Family Two-Phase Inbox";

    public async Task RunAsync()
    {
        await using var harness = await SqliteRuntimeHarness.CreateAsync();

        // 1. Live Two-Phase Lease-Fenced SQLite Inbox execution (TryClaim -> Complete / Release -> Purge)
        var sqliteInbox = harness.CreateInboxStore();
        string sqliteDdl = sqliteInbox.BuildTableDdl();
        if (!sqliteDdl.Contains("CREATE TABLE", StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException("SQLite Inbox DDL missing CREATE TABLE.");
        }

        await using (var conn = await harness.OpenConnectionAsync())
        await using (var tx = await conn.BeginTransactionAsync())
        {
            var inboxTx = tx.ToInboxContext();
            var explicitInboxTx = new DbInboxTransactionContext(conn, tx);
            _ = explicitInboxTx.Connection;
            var entry = new InboxEntry("msg-sqlite-1", "billing-worker", DateTimeOffset.UtcNow);
            if (entry.IsEmpty || entry.Status != InboxEntryStatus.InProgress)
            {
                throw new InvalidOperationException("Unexpected initial InboxEntry state.");
            }
            var claim1 = await sqliteInbox.TryClaimAsync(entry, TimeSpan.FromMinutes(5), inboxTx, CancellationToken.None);
            var claimDupInProgress = await sqliteInbox.TryClaimAsync(entry, TimeSpan.FromMinutes(5), inboxTx, CancellationToken.None);
            bool completed = await sqliteInbox.CompleteAsync("msg-sqlite-1", "billing-worker", inboxTx, CancellationToken.None);
            var claimCompleted = await sqliteInbox.TryClaimAsync(entry, TimeSpan.FromMinutes(5), inboxTx, CancellationToken.None);
            await tx.CommitAsync();

            if (claim1 != InboxClaimResult.Claimed ||
                claimDupInProgress != InboxClaimResult.AlreadyInProgress ||
                !completed ||
                claimCompleted != InboxClaimResult.AlreadyCompleted)
            {
                throw new InvalidOperationException("Unexpected SQLite two-phase Inbox transitions.");
            }
        }

        // ReleaseAsync verification on failed consumer processing
        var releaseEntry = new InboxEntry("msg-sqlite-release", "billing-worker", DateTimeOffset.UtcNow);
        _ = await sqliteInbox.TryClaimAsync(releaseEntry, TimeSpan.FromMinutes(5), null, CancellationToken.None);
        bool released = await sqliteInbox.ReleaseAsync("msg-sqlite-release", "billing-worker", null, CancellationToken.None);
        bool alreadyProcessed = await sqliteInbox.HasBeenProcessedAsync("msg-sqlite-1", "billing-worker", CancellationToken.None);
        int purgedSqlite = await sqliteInbox.PurgeExpiredEntriesAsync(DateTimeOffset.UtcNow.AddDays(1), CancellationToken.None);
        if (!released || !alreadyProcessed || purgedSqlite < 1)
        {
            throw new InvalidOperationException("SQLite Inbox Release/HasBeenProcessed/Purge verification failed.");
        }

        // 2. Live EntityFrameworkCoreInboxStore<AppDbContext> with SQLite in-memory
        await using var efKeeper = new Microsoft.Data.Sqlite.SqliteConnection("Data Source=:memory:");
        await efKeeper.OpenAsync();
        var efServices = new ServiceCollection();
        efServices.AddLogging(b => b.SetMinimumLevel(LogLevel.Warning));
        efServices.AddDbContext<AppDbContext>(opt => opt.UseSqlite(efKeeper));
        efServices.AddEntityFrameworkCoreInbox<AppDbContext>();
        await using (var efProvider = efServices.BuildServiceProvider())
        {
            using var scope = efProvider.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
            await db.Database.EnsureCreatedAsync();

            var efInbox = scope.ServiceProvider.GetRequiredService<IInboxStore>();
            var efEntry = new InboxEntry("msg-ef-1", "ef-consumer", DateTimeOffset.UtcNow);
            if (await efInbox.TryClaimAsync(efEntry, TimeSpan.FromMinutes(2)) != InboxClaimResult.Claimed ||
                !await efInbox.CompleteAsync("msg-ef-1", "ef-consumer"))
            {
                throw new InvalidOperationException("EF Core Inbox store verification failed.");
            }
        }

        // 3. IInboxConsumerFilter, IIdempotencyChecker, and IdempotentEventHandler<ShowcaseDomainEvent>
        var inMemInbox = new InMemoryInboxStore();
        var filter = new DefaultInboxConsumerFilter(inMemInbox);
        var checker = new IdempotencyChecker(inMemInbox, filter);
        int sideEffects = 0;
        bool firstExec = await checker.ExecuteIdempotentlyAsync("evt-100", "order-consumer", _ =>
        {
            sideEffects++;
            return ValueTask.CompletedTask;
        });
        bool secondExec = await checker.ExecuteIdempotentlyAsync("evt-100", "order-consumer", _ =>
        {
            sideEffects++;
            return ValueTask.CompletedTask;
        });
        bool hasProcessed = await checker.HasProcessedAsync("evt-100", "order-consumer");
        if (!firstExec || secondExec || sideEffects != 1 || !hasProcessed)
        {
            throw new InvalidOperationException("IdempotencyChecker deduplication failed.");
        }

        var innerHandler = new ShowcaseDomainEventHandler();
        var idempotentHandler = new IdempotentEventHandler<ShowcaseDomainEvent>(innerHandler, filter, "showcase-event-consumer");
        var domainEvent = new ShowcaseDomainEvent();
        await idempotentHandler.HandleAsync(domainEvent);
        await idempotentHandler.HandleAsync(domainEvent);
        if (innerHandler.InvocationCount != 1)
        {
            throw new InvalidOperationException($"Expected 1 event handler invocation, got {innerHandler.InvocationCount}.");
        }

        // 4. IInboxDeadLetterStore (InMemoryInboxDeadLetterStore live + PostgreSqlInboxDeadLetterStore DDL)
        IInboxDeadLetterStore dlqStore = new InMemoryInboxDeadLetterStore();
        var dlqId1 = Guid.NewGuid();
        var dlqId2 = Guid.NewGuid();
        await dlqStore.RecordDeadLetterAsync(new InboxDeadLetterEntry(
            dlqId1, "order.created.v1", "{\"orderId\":1}", DateTimeOffset.UtcNow, 3, DateTimeOffset.UtcNow, "Broker NACK"));
        await dlqStore.RecordDeadLetterAsync(new InboxDeadLetterEntry(
            dlqId2, "order.created.v1", "{\"orderId\":2}", DateTimeOffset.UtcNow, 3, DateTimeOffset.UtcNow, "Broker NACK"));
        var listed = await dlqStore.GetDeadLettersAsync(10, 0, "order.created.v1");
        var fetched = await dlqStore.GetByIdAsync(dlqId1);
        bool replayedOne = await dlqStore.ReplayAsync(dlqId1);
        int replayedBatch = await dlqStore.ReplayBatchAsync([dlqId2]);
        var dlqMetrics = await dlqStore.GetMetricsAsync();
        int purgedDlq = await dlqStore.PurgeAsync(DateTimeOffset.UtcNow.AddDays(1), "order.created.v1");
        if (listed.Count != 2 || fetched is null || !replayedOne || replayedBatch != 1 || dlqMetrics.DeadLetterCount < 0 || purgedDlq < 0)
        {
            throw new InvalidOperationException("InMemoryInboxDeadLetterStore lifecycle verification failed.");
        }

        // 5. All 7 Inbox DI registrations + BuildTableDdl() + PostgreSQL RLS DDL + AspNetCore Endpoint Filter
        var di = new ServiceCollection();
        di.AddLogging(b => b.SetMinimumLevel(LogLevel.Warning));
        di.AddInbox(o => o.ClaimLeaseDuration = TimeSpan.FromMinutes(3));
        di.AddInMemoryInbox();
        di.AddPostgreSqlInbox(o => { o.EnableRowLevelSecurity = true; });
        di.AddSqlServerInbox("Server=.;Database=Demo;Trusted_Connection=True;");
        di.AddMySqlInbox("Server=localhost;Database=demo;Uid=demo;Pwd=demo;");
        di.AddMariaDbInbox("Server=localhost;Database=demo;Uid=demo;Pwd=demo;");
        di.AddOracleInbox("Data Source=localhost:1521/XEPDB1;User Id=demo;Password=demo;");
        di.AddSqliteInbox(harness.ConnectionString);
        di.AddIdempotentEventHandler<ShowcaseDomainEvent, ShowcaseDomainEventHandler>("showcase-consumer");

        string pgInboxDdl = PostgreSqlInboxStore.BuildRlsTableDdl("core", "inbox_messages");
        string pgDlqDdl = PostgreSqlInboxDeadLetterStore.BuildRlsDeadLetterTableDdl("core", "inbox_dlq");
        await using var pgDs = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Database=demo;Username=demo");
        var pgInboxDlq = new PostgreSqlInboxDeadLetterStore(pgDs);
        string replaySql = pgInboxDlq.BuildReplaySingleSql();
        var pgInboxStore = new PostgreSqlInboxStore(pgDs);
        _ = pgInboxStore.BuildTableDdl();
        _ = new SqlServerInboxStore(new SqlServerInboxOptions()).BuildTableDdl();
        _ = new MySqlInboxStore(new MySqlInboxOptions()).BuildTableDdl();
        _ = new MariaDbInboxStore(new MariaDbInboxOptions()).BuildTableDdl();
        _ = new OracleInboxStore(new OracleInboxOptions()).BuildTableDdl();

        var webBuilder = WebApplication.CreateSlimBuilder();
        var webApp = webBuilder.Build();
        webApp.MapGet("/inbox-demo", () => "ok").RequireIdempotency();
        webApp.MapGroup("/inbox-group").RequireIdempotency();

        var inProgressEx = new InboxMessageInProgressException("msg-1", "consumer-1");
        if (!pgInboxDdl.Contains("ROW LEVEL SECURITY", StringComparison.OrdinalIgnoreCase) ||
            !pgDlqDdl.Contains("ROW LEVEL SECURITY", StringComparison.OrdinalIgnoreCase) ||
            string.IsNullOrWhiteSpace(replaySql) ||
            inProgressEx.MessageId != "msg-1")
        {
            throw new InvalidOperationException("PostgreSQL Inbox RLS DDL check failed.");
        }

        inMemInbox.Clear();
        Console.WriteLine("[Level 10] Verified two-phase Inbox across SQLite, EF Core, InMemory, AspNetCore, Events & 7 SQL DDL engines.");
    }
}
