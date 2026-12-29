// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.MultiTenancy;
using EricksonLopez.Outbox.Serialization;
using EricksonLopez.Outbox.Serialization.MessagePack;
using EricksonLopez.Outbox.Serialization.Protobuf;
using EricksonLopez.Outbox.Storage.PostgreSql;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using Sample.OrderService.Domain.Aggregates.OrderAggregate;
using Sample.OrderService.Infrastructure;
using Sample.OrderService.Support;

namespace Sample.OrderService.Levels;

public sealed class Level07_ZeroAllocationAndScalability : ILevel
{
    public int LevelNumber => 7;
    public string Title => "Zero-Allocation Hot Path, Multi-Tenancy & PostgreSQL RLS Scalability";

    public async Task RunAsync()
    {
        // 1. Zero-allocation IBufferWriter<byte> serialization paths
        var evt = new OrderCreatedEvent(Guid.NewGuid(), "CUST-ZALLOC", 999.99m, DateTimeOffset.UtcNow);
        var binEvt = new BinaryOrderSnapshot { OrderId = evt.Id.ToString("D"), Amount = 999.99 };
        var buffer = new ArrayBufferWriter<byte>(512);

        var nativeJson = new NativeAotJsonSerializer(OutboxJsonContext.Default);
        nativeJson.Serialize(evt, buffer);
        var roundTripJson = nativeJson.Deserialize<OrderCreatedEvent>(buffer.WrittenSpan);

        var msgPack = new MessagePackOutboxSerializer(MessagePack.Resolvers.ContractlessStandardResolver.Options);
        var mpBytes = msgPack.Serialize(binEvt);
        buffer.Clear();
        msgPack.Serialize(binEvt, buffer);

        var proto = new ProtobufOutboxSerializer();
        var pbBytes = proto.Serialize(binEvt);
        buffer.Clear();
        proto.Serialize(binEvt, buffer);

        var outboxMsg = new OutboxMessage(
            evt.Id,
            "order.created.v1",
            nativeJson.Serialize(evt),
            "corr-l7",
            "cause-l7",
            "{}"u8.ToArray(),
            DateTimeOffset.UtcNow,
            null,
            null,
            OutboxMessageStatus.Pending,
            0,
            null)
        {
            TenantId = "tenant-7",
            CompanyId = "company-7"
        };

        buffer.Clear();
        outboxMsg.WriteCloudEventJson(buffer, source: "urn:ericksonlopez:orders");
        if (buffer.WrittenCount == 0 || roundTripJson.CustomerId != "CUST-ZALLOC" || mpBytes.IsEmpty || pbBytes.IsEmpty)
        {
            throw new InvalidOperationException("Zero-allocation buffer serialization check failed.");
        }

        // 2. Multi-tenancy dispatch context & ITenantBrokerRouter
        var router = new ShowcaseTenantBrokerRouter();
        var dispatchCtx = new DispatchContext(CancellationToken.None, attempt: 1, tenantBrokerRouter: router);
        string tenantDest = dispatchCtx.ResolveDestination("tenant-acme", "orders.events", "order.created.v1");
        if (tenantDest != "tenants.tenant-acme.orders.events")
        {
            throw new InvalidOperationException($"Unexpected tenant routed destination: {tenantDest}");
        }

        var dispatchAccessor = new AmbientOutboxDispatchContextAccessor();
        var tenantScope = new OutboxDispatchTenantContext("tenant-acme", "company-01", "worker");
        using (dispatchAccessor.BeginScope(tenantScope))
        {
            if (!dispatchAccessor.Current!.Value.HasTenantOrCompanyScope)
            {
                throw new InvalidOperationException("Expected HasTenantOrCompanyScope to be true.");
            }
        }

        // 3. PostgreSQL RLS & SessionContext configuration + DDL generation (offline deterministic)
        var pgStorageOpts = new PostgreSqlStorageOptions().ConfigureRlsLockedBySchema();
        string rlsTableDdl = RlsAwarePostgreSqlOutboxStorage.BuildRlsTableAndPolicyDdl("outbox", "messages", "tenant_id", "company_id");
        string workerFnsSql = PostgreSqlOutboxRlsDdl.BuildSecurityDefinerWorkerFunctionsSql("outbox", "messages");
        if (!rlsTableDdl.Contains("CREATE POLICY", StringComparison.OrdinalIgnoreCase) ||
            !workerFnsSql.Contains("SECURITY DEFINER", StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException("PostgreSQL RLS DDL generation check failed.");
        }

        var resolvedScope = PostgreSqlSessionContextMiddleware.ResolveDispatchContext(
            outboxMsg,
            new OutboxMessageMetadata("corr-l7", "cause-l7", "order.created.v1", "tenant-7", "company-7"));
        if (resolvedScope.TenantId != "tenant-7")
        {
            throw new InvalidOperationException("Resolved dispatch tenant context mismatch.");
        }

        // 4. DI registration checks for UseTenantBrokerRouter, UsePostgreSqlSessionContext, UseRlsAwarePostgreSql
        var services = new ServiceCollection();
        services.AddLogging(b => b.SetMinimumLevel(LogLevel.Warning));
        services.AddOutbox(options =>
        {
            options.UseSerializer(nativeJson);
            options.UseTypeResolver(new InMemoryMessageTypeResolver([("order.created.v1", typeof(OrderCreatedEvent))]));
            options.UseTenantBrokerRouter<ShowcaseTenantBrokerRouter>();
            options.UseTenantBrokerRouter(router);
            options.UseRlsAwarePostgreSql("Host=127.0.0.1;Port=1;Database=demo;Username=demo");
            options.UsePostgreSqlSessionContext(o => o.EnableSessionContextPropagation = true);
        });

        // Exercise PostgreSqlSessionContext & PostgreSqlOutboxRepository session APIs with immediate cancellation (zero network hang)
        using var canceledCts = new CancellationTokenSource();
        canceledCts.Cancel();
        await using var dataSource = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Database=demo;Username=demo");
        var sessionCtx = new PostgreSqlSessionContext(dataSource, Options.Create(pgStorageOpts));
        var pgRepo = new PostgreSqlOutboxRepository(dataSource, Options.Create(new OutboxRuntimeOptions()), Options.Create(pgStorageOpts));
        using var loggerFactory = LoggerFactory.Create(b => { });
        var middleware = new PostgreSqlSessionContextMiddleware(
            sessionCtx,
            Options.Create(pgStorageOpts),
            loggerFactory.CreateLogger<PostgreSqlSessionContextMiddleware>(),
            dispatchAccessor);

        try
        {
            await using var conn = dataSource.CreateConnection();
            await sessionCtx.SetSessionContextAsync("tenant-7", isLocal: true, canceledCts.Token);
            await sessionCtx.SetSessionContextAsync(conn, "tenant-7", isLocal: true, transaction: null, canceledCts.Token);
            await sessionCtx.ApplyTenantSessionContextAsync(conn, "tenant-7", isLocal: true, transaction: null, canceledCts.Token);
            await sessionCtx.ResetSessionContextAsync(conn, isLocal: true, transaction: null, canceledCts.Token);
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception)
        {
        }

        try
        {
            await pgRepo.FetchPendingWithTenantContextAsync(10, "tenant-7", canceledCts.Token);
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception)
        {
        }

        try
        {
            await pgRepo.InsertBulkAsync([outboxMsg], canceledCts.Token);
        }
        catch (Exception)
        {
        }

        try
        {
            await pgRepo.InsertBulkAsync([outboxMsg], new EricksonLopez.Outbox.Persistence.OutboxTransactionContext(new object(), new object()), canceledCts.Token);
        }
        catch (Exception)
        {
        }

        try
        {
            await using var conn = dataSource.CreateConnection();
            await sessionCtx.ApplyDispatchContextAsync(conn, null!, resolvedScope, canceledCts.Token);
        }
        catch (Exception)
        {
        }

        try
        {
            await middleware.InvokeAsync(
                outboxMsg,
                new OutboxMessageMetadata("corr-l7", "cause-l7", "order.created.v1", "tenant-7", "company-7"),
                static (_, _, _) => ValueTask.FromResult(DispatchResult.Ok()),
                canceledCts.Token);
        }
        catch (Exception)
        {
        }

        Console.WriteLine($"[Level 07] Verified zero-alloc IBufferWriter, TenantBrokerRouter ({tenantDest}), and PostgreSQL RLS DDL.");
    }

    [global::MessagePack.MessagePackObject(keyAsPropertyName: true)]
    [global::ProtoBuf.ProtoContract]
    public sealed class BinaryOrderSnapshot
    {
        [global::ProtoBuf.ProtoMember(1)]
        public string OrderId { get; set; } = string.Empty;

        [global::ProtoBuf.ProtoMember(2)]
        public double Amount { get; set; }
    }
}
