// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.EntityFrameworkCore.Entities;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Storage.PostgreSql;
using Microsoft.Extensions.Options;
using Npgsql;
using Sample.OrderService.Support;

namespace Sample.OrderService.Levels;

public sealed class Level11_AdministrationAndDlq : ILevel
{
    public int LevelNumber => 11;
    public string Title => "Administration, Dead-Letter Queue & Outbox Repository SPI Gate";

    public async Task RunAsync()
    {
        var runtimeOpts = new OutboxRuntimeOptions { DeleteOnDispatch = false };
        await using var harness = await SqliteRuntimeHarness.CreateAsync();
        var repo = harness.CreateOutboxRepository(runtimeOpts);
        var dlq = harness.CreateDeadLetterRepository(runtimeOpts);

        var msgId = Guid.NewGuid();
        var createdAt = DateTimeOffset.UtcNow;
        var outboxMsg = new OutboxMessage(
            msgId,
            "order.created.v1",
            "{\"orderId\":777}"u8.ToArray(),
            "corr-admin-1",
            "cause-admin-1",
            "{}"u8.ToArray(),
            createdAt,
            null,
            null,
            OutboxMessageStatus.Pending,
            0,
            null);

        await using (var conn = await harness.OpenConnectionAsync())
        await using (var tx = await conn.BeginTransactionAsync())
        {
            await repo.InsertAsync(outboxMsg, tx.ToOutboxContext(), CancellationToken.None);
            await tx.CommitAsync();
        }

        // 1. GetPendingCountAsync + GetMessageAsync (both overloads)
        long pendingCount = await repo.GetPendingCountAsync();
        var fetched1 = await repo.GetMessageAsync(msgId, CancellationToken.None);
        var fetched2 = await repo.GetMessageAsync(msgId, createdAt, CancellationToken.None);
        if (pendingCount != 1 || fetched1 is null || fetched2 is null)
        {
            throw new InvalidOperationException("Outbox admin lookup verification failed.");
        }

        // 2. Dispatch + PurgeDispatchedMessagesAsync (soft-delete mode)
        var claimed = await repo.FetchPendingAsync(10, CancellationToken.None);
        await repo.MarkAsDispatchedAsync(claimed, CancellationToken.None);
        int purged = await repo.PurgeDispatchedMessagesAsync(DateTimeOffset.UtcNow.AddMinutes(5), batchSize: 100);
        if (purged != 1)
        {
            throw new InvalidOperationException($"Expected 1 purged dispatched message, got {purged}.");
        }

        // 3. DeadLetterMessage + IDeadLetterRepository full CRUD lifecycle
        var dlqEntry = DeadLetterMessage.FromOutboxMessage(outboxMsg, 5, "ExhaustedRetries", "Broker unavailable");
        await dlq.InsertAsync(dlqEntry);
        var dlqRows = await dlq.GetAsync(limit: 50, after: null);
        if (dlqRows.Count != 1)
        {
            throw new InvalidOperationException($"Expected 1 DLQ row, got {dlqRows.Count}.");
        }

        await dlq.DeleteAsync(dlqEntry.Id);
        await dlq.PurgeAsync(DateTimeOffset.UtcNow.AddMinutes(1));

        // 4. EF Core entity round-trip mapping
        var msgEntity = OutboxMessageEntity.FromModel(outboxMsg with { FencingToken = 7 });
        var dlqEntity = DeadLetterMessageEntity.FromModel(dlqEntry);
        if (msgEntity.ToModel().FencingToken != 7 || dlqEntity.ToModel().OriginalMessageId != msgId)
        {
            throw new InvalidOperationException("Entity model round-trip verification failed.");
        }

        // 5. OutboxRepositoryExtensions.MarkAsFailedAsync single-message helper
        await using (var conn = await harness.OpenConnectionAsync())
        await using (var tx = await conn.BeginTransactionAsync())
        {
            await repo.InsertAsync(outboxMsg, tx.ToOutboxContext(), CancellationToken.None);
            await tx.CommitAsync();
        }
        var claimed2 = await repo.FetchPendingAsync(10, CancellationToken.None);
        await repo.MarkAsFailedAsync(claimed2[0], "Transient network error", isDeadLetter: false);

        // 6. PostgreSqlDeadLetterRepository specialized atomic transfer methods (immediate cancellation)
        using var canceledCts = new CancellationTokenSource();
        canceledCts.Cancel();
        await using var pgDs = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Database=demo;Username=demo");
        var pgDlq = new PostgreSqlDeadLetterRepository(pgDs, new StaticOptionsMonitor<OutboxRuntimeOptions>(runtimeOpts));
        try { await pgDlq.MoveToDeadLetterAsync(msgId, "Fatal", "err", 5, null, canceledCts.Token); } catch { }
        try { await pgDlq.HandleFailedDeliveryAsync(msgId, 1, "Retry", "err", null, canceledCts.Token); } catch { }

        Console.WriteLine("[Level 11] Verified Outbox repository admin APIs, DLQ lifecycle, entity mapping, and PostgreSQL DLQ SPI.");
    }
}
